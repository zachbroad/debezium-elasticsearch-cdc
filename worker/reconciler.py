"""Reconciler: full sweep that re-indexes every product and removes ES docs
whose rows no longer exist in Postgres.

Run it manually (or on a schedule) to repair drift the streaming path missed,
e.g. if the worker was down longer than Kafka retention:

    docker compose run --rm worker python reconciler.py
"""

import logging
import os

import psycopg
from elasticsearch import Elasticsearch

import worker

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("reconciler")

BATCH = 500


def main():
    es = Elasticsearch(os.environ.get("ELASTICSEARCH_URL", "http://localhost:9200"))
    es.options(ignore_status=400).indices.create(index=worker.INDEX, **worker.INDEX_MAPPING)
    pg = psycopg.connect(worker.POSTGRES_DSN, autocommit=True)

    with pg.cursor() as cur:
        cur.execute("SELECT id FROM products")
        pg_ids = {pid for (pid,) in cur.fetchall()}

    es_ids = set()
    resp = es.search(index=worker.INDEX, scroll="1m", size=1000, _source=False, query={"match_all": {}})
    while resp["hits"]["hits"]:
        es_ids |= {int(h["_id"]) for h in resp["hits"]["hits"]}
        resp = es.scroll(scroll_id=resp["_scroll_id"], scroll="1m")

    stale = es_ids - pg_ids
    log.info("postgres: %d products, elasticsearch: %d docs, stale: %d", len(pg_ids), len(es_ids), len(stale))

    # flush() upserts everything still in Postgres and deletes anything stale.
    ids = list(pg_ids | stale)
    for i in range(0, len(ids), BATCH):
        worker.flush(pg, es, set(ids[i : i + BATCH]))

    log.info("reconciliation complete")


if __name__ == "__main__":
    main()
