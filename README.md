# Postgres → Elasticsearch CDC Demo

Syncs a multi-table Postgres aggregate into a single Elasticsearch index using
**Kafka + Debezium + a search worker**, with a tiny CRUD web app to drive it.

```
Postgres ──(logical replication / pgoutput)──▶ Debezium Connect ──▶ Kafka (topic per table)
                                                                        │
                                                                        ▼
                                                                  search worker
                                                          (re-fetch aggregate from PG,
                                                           bulk upsert into ES)
```

The key idea: **CDC events are dirty-notifications, not data**. The worker
never rebuilds state from events. On any change it resolves which product ids
are affected, re-fetches the full aggregate from Postgres (the source of
truth) in one query, and upserts it into Elasticsearch.

## Run it

```sh
docker compose up --build
```

Then open **http://localhost:8000**.

| Service       | URL                    |
|---------------|------------------------|
| CRUD app      | http://localhost:8000  |
| Elasticsearch | http://localhost:9200  |
| Kafka Connect | http://localhost:8083  |
| Postgres      | localhost:5432 (postgres/postgres) |

## The demo

1. Open [/search](http://localhost:8000/search) in one tab — it queries
   **Elasticsearch only** and auto-refreshes every 2 seconds.
2. Open [/brands](http://localhost:8000/brands) in another tab and rename
   *Acme* to *Acme Corp*.
3. Watch every Acme product update in the search tab within ~a second —
   a one-row change to `brands` fanned out to re-index every product document
   that denormalizes the brand name.
4. Add a review on a product page → `avg_rating` / review count tick up in search.
5. Delete a product → it disappears from search.
6. Kill the worker, make changes, restart it — it catches up from Kafka:

   ```sh
   docker compose stop worker
   # ...rename brands, add products...
   docker compose start worker
   ```

The CRUD app writes **only to Postgres**; it has no indexing code at all.
The pipeline picks everything up from the WAL.

## Pieces

| Path | What it is |
|------|------------|
| `postgres/init.sql` | Schema (brands → categories → products → reviews), the `cdc_publication` publication, seed data |
| `debezium/register-connector.json` | Debezium Postgres connector config (`pgoutput`, topic per table) |
| `worker/worker.py` | Consume CDC topics → resolve dirty product ids → re-fetch aggregate → versioned bulk upsert |
| `worker/reconciler.py` | Full-sweep repair job for drift (run manually) |
| `app/` | FastAPI + Jinja CRUD frontend; `/search` is the only ES read path |

## Consistency mechanics

- **At-least-once + idempotent**: Kafka offsets are committed only after the
  ES bulk write succeeds; replays are harmless because the worker re-fetches
  current state from Postgres.
- **Out-of-order protection**: documents are indexed with
  `version_type=external_gte` using the Postgres WAL position read at fetch
  time, so a slow/stale write can never clobber a newer document.
- **Deletes**: a dirty id whose row no longer exists in Postgres becomes a
  versioned ES delete.
- **Debounce**: dirty ids are coalesced for 500ms before flushing, so a brand
  rename touching thousands of products becomes a few bulk requests.
- **Reconciliation**: `reconciler.py` re-indexes everything and removes stale
  docs, closing the "worker was down longer than Kafka retention" hole:

  ```sh
  docker compose run --rm worker python reconciler.py
  ```

## Poke at the internals

```sh
# Raw CDC events for the brands table
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic cdc.public.brands --from-beginning

# Connector status
curl -s localhost:8083/connectors/catalog-cdc/status | jq

# What's in the index
curl -s 'localhost:9200/products/_search?pretty&size=3'
```
