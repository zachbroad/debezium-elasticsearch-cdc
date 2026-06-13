"""Search worker: consumes Debezium CDC events and keeps the Elasticsearch
`products` index in sync with the Postgres aggregate.

CDC events are treated as dirty-notifications only. On any event we resolve
which product ids are affected, then re-fetch the full aggregate from Postgres
(the source of truth) and bulk-upsert into Elasticsearch.
"""

import json
import logging
import os
import time

import psycopg
from confluent_kafka import Consumer
from elasticsearch import Elasticsearch, helpers

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("worker")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
POSTGRES_DSN = os.environ.get("POSTGRES_DSN", "postgresql://postgres:postgres@localhost:5432/catalog")
ELASTICSEARCH_URL = os.environ.get("ELASTICSEARCH_URL", "http://localhost:9200")

TOPICS = ["cdc.public.brands", "cdc.public.categories", "cdc.public.products", "cdc.public.reviews"]
INDEX = "products"
FLUSH_INTERVAL = 0.5  # seconds to coalesce dirty ids before re-fetching

INDEX_MAPPING = {
    "mappings": {
        "properties": {
            "name": {"type": "text"},
            "description": {"type": "text"},
            "brand_name": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
            "category_path": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
            "price": {"type": "float"},
            "sale_price": {"type": "float"},
            "on_sale": {"type": "boolean"},
            "avg_rating": {"type": "float"},
            "review_count": {"type": "integer"},
        }
    }
}

# Re-fetch the full search document for a set of product ids, plus a global
# version (current WAL position) used for optimistic concurrency in ES.
AGGREGATE_SQL = """
WITH RECURSIVE cat_path AS (
    SELECT id, parent_id, name::text AS path
    FROM categories WHERE parent_id IS NULL
    UNION ALL
    SELECT c.id, c.parent_id, cp.path || ' > ' || c.name
    FROM categories c JOIN cat_path cp ON c.parent_id = cp.id
)
SELECT p.id,
       p.name,
       p.description,
       p.price,
       p.sale_price,
       b.name AS brand_name,
       cp.path AS category_path,
       COALESCE(ROUND(AVG(r.rating)::numeric, 2), 0) AS avg_rating,
       COUNT(r.id) AS review_count
FROM products p
JOIN brands b ON b.id = p.brand_id
LEFT JOIN cat_path cp ON cp.id = p.category_id
LEFT JOIN reviews r ON r.product_id = p.id
WHERE p.id = ANY(%(ids)s)
GROUP BY p.id, p.name, p.description, p.price, p.sale_price, b.name, cp.path
"""

PRODUCTS_FOR_BRAND_SQL = "SELECT id FROM products WHERE brand_id = %s"

PRODUCTS_FOR_CATEGORY_SQL = """
WITH RECURSIVE subcats AS (
    SELECT id FROM categories WHERE id = %s
    UNION ALL
    SELECT c.id FROM categories c JOIN subcats s ON c.parent_id = s.id
)
SELECT id FROM products WHERE category_id IN (SELECT id FROM subcats)
"""

WAL_VERSION_SQL = "SELECT (pg_current_wal_lsn() - '0/0'::pg_lsn)::bigint"


def row_change(value: dict) -> tuple[str, dict]:
    """Return (op, row) from a Debezium envelope; row is `after` or `before` for deletes."""
    op = value.get("op")
    row = value.get("after") or value.get("before") or {}
    return op, row


def resolve_dirty(pg, topic: str, value: dict) -> set[int]:
    """Map a CDC event to the set of affected product ids."""
    op, row = row_change(value)
    table = topic.rsplit(".", 1)[-1]
    if table == "products":
        return {row["id"]}
    if table == "reviews":
        return {row["product_id"]}
    with pg.cursor() as cur:
        if table == "brands":
            cur.execute(PRODUCTS_FOR_BRAND_SQL, (row["id"],))
        else:  # categories
            cur.execute(PRODUCTS_FOR_CATEGORY_SQL, (row["id"],))
        return {pid for (pid,) in cur.fetchall()}


def flush(pg, es, dirty: set[int]):
    """Re-fetch aggregates for dirty ids and upsert/delete in Elasticsearch."""
    with pg.cursor() as cur:
        cur.execute(WAL_VERSION_SQL)
        version = cur.fetchone()[0]
        cur.execute(AGGREGATE_SQL, {"ids": list(dirty)})
        rows = cur.fetchall()
        cols = [d.name for d in cur.description]

    docs = []
    for r in rows:
        doc = dict(zip(cols, r))
        doc["price"] = float(doc["price"])
        doc["sale_price"] = float(doc["sale_price"]) if doc["sale_price"] is not None else None
        doc["on_sale"] = doc["sale_price"] is not None
        doc["avg_rating"] = float(doc["avg_rating"])
        docs.append(doc)

    actions = [
        {
            "_op_type": "index",
            "_index": INDEX,
            "_id": doc.pop("id"),
            "version": version,
            "version_type": "external_gte",
            "_source": doc,
        }
        for doc in docs
    ]
    # Dirty ids with no row in Postgres anymore are deletes.
    found = {doc["_id"] for doc in actions}
    actions += [
        {
            "_op_type": "delete",
            "_index": INDEX,
            "_id": pid,
            "version": version,
            "version_type": "external_gte",
        }
        for pid in dirty
        if pid not in found
    ]

    ok, errors = helpers.bulk(es, actions, raise_on_error=False, raise_on_exception=False)
    # 404 deletes and 409 version conflicts are expected under replay/races.
    real_errors = [
        e for e in errors
        if next(iter(e.values()))["status"] not in (404, 409)
    ]
    if real_errors:
        raise RuntimeError(f"bulk indexing failed: {real_errors}")
    log.info("flushed %d upserts / %d deletes (version %d)", len(found), len(dirty) - len(found), version)


def wait_for(label: str, check, attempts: int = 60, delay: float = 2.0):
    """Retry `check` until it returns without raising. Dependencies (DNS,
    Elasticsearch, Postgres) can lag behind container start, so we back off
    instead of crash-looping."""
    last = None
    for _ in range(attempts):
        try:
            return check()
        except Exception as e:  # noqa: BLE001 - any connection failure is retryable
            last = e
            log.info("waiting for %s (%s)...", label, type(e).__name__)
            time.sleep(delay)
    raise RuntimeError(f"{label} not reachable after {attempts} attempts: {last}")


def main():
    es = Elasticsearch(ELASTICSEARCH_URL)
    wait_for("elasticsearch", es.info)
    es.options(ignore_status=400).indices.create(index=INDEX, **INDEX_MAPPING)

    pg = wait_for("postgres", lambda: psycopg.connect(POSTGRES_DSN, autocommit=True))

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "search-worker",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        # Debezium creates topics on its first event; don't spam logs before then.
        "allow.auto.create.topics": True,
    })
    consumer.subscribe(TOPICS)
    log.info("consuming %s", TOPICS)

    dirty: set[int] = set()
    deadline = None
    while True:
        msg = consumer.poll(timeout=0.2)
        if msg is not None and msg.error() is None and msg.value() is not None:
            value = json.loads(msg.value())
            if value:
                dirty |= resolve_dirty(pg, msg.topic(), value)
                deadline = deadline or time.monotonic() + FLUSH_INTERVAL
        if dirty and time.monotonic() >= deadline:
            flush(pg, es, dirty)
            consumer.commit(asynchronous=False)  # offsets commit only after ES write succeeds
            dirty.clear()
            deadline = None


if __name__ == "__main__":
    main()
