# Hive Partitioned External Tables — local setup

Hive partitioned external tables read their data from GCS, so testing them
locally needs two processes: a fake GCS server and the emulator, with
`STORAGE_EMULATOR_HOST` pointing the emulator at the fake.

```
  example.py ──► bigquery-emulator :9050 ──► fake-gcs-server :4443
   (client)        (host binary)               (docker)
```

## Layout

```
data/hive-demo/                                  seed objects, one dir per bucket
  events/dt=2024-01-01/country=US/part-000.jsonl NEWLINE_DELIMITED_JSON
  metrics/dt=2024-01-01/region=eu/part-000.csv   headerless CSV
```

`dt`, `country` and `region` exist only in the object path — that is the whole
point of hive partitioning. Like Cloud BigQuery, the emulator infers those
columns (names, order, and types) from the layout and appends them to the table
schema, so **the schema you supply at create time must not declare them**. A
schema that does is rejected, which is also what Cloud BigQuery does.

## Run it

```bash
make setup          # start fake GCS, build ../../bigquery-emulator
make emulator/run   # foreground; leave running
```

Then, in another shell:

```bash
pip install google-cloud-bigquery google-cloud-storage
make run
```

`example.py` creates both external tables, queries them, uploads a new object,
and re-queries to show incremental ingestion. Every check prints PASS/FAIL:

```
PASS  JSON partitions are read from the object path
PASS  partition columns are usable as query predicates
PASS  headerless CSV keeps every row
PASS  declaring a partition column is rejected
PASS  objects added after creation are ingested on the next query
PASS  re-querying does not double-ingest
```

Tear down with `make gcs/down`.

## Talking to it yourself

The emulator is a normal BigQuery endpoint on `http://localhost:9050`, project
`test`:

```bash
bq --api http://0.0.0.0:9050 query --project_id=test --nouse_legacy_sql \
  'SELECT dt, country, COUNT(*) FROM hive.events GROUP BY 1, 2'
```

The fake GCS server is a normal GCS JSON endpoint on `http://localhost:4443`:

```bash
curl -s 'http://localhost:4443/storage/v1/b/hive-demo/o' | jq '.items[].name'
```

To add a partition, upload an object under a new `key=value` directory; the next
query against the table picks it up.

## Notes and current limits

- Supported source formats are `NEWLINE_DELIMITED_JSON` and `CSV`. A source URI
  may contain at most one `*`.
- Partition column types follow the partitioning mode: `AUTO` infers
  INTEGER/DATE/TIMESTAMP/STRING from the observed values, `STRINGS` makes them
  all STRING, and `CUSTOM` takes names and types from the `{key:TYPE}` segments
  of `sourceUriPrefix`. Every object must carry the same keys in the same order.
- An explicit schema is required for the non-partition columns; schema
  autodetection for external tables is not implemented.
- `sourceUriPrefix` is honored. Without it, every `key=value` directory segment
  in the object path is treated as a partition column, including any above the
  partition root.
- Every object matched by a source URI must live under `key=value` directories
  and must be readable in the table's source format — a stray `_SUCCESS` file
  under the prefix will fail the query.
- Ingestion is incremental and tracked in memory per table. Restarting the
  emulator against a **persistent** `--database` file re-ingests every object
  and therefore duplicates rows; use the default in-memory database, or recreate
  the table after a restart.
- Every query refreshes every hive partitioned table in the project, which means
  a GCS list per table per query. That is fine for tests, not for volume.
- A table whose source cannot be read logs a warning and serves whatever was
  already ingested, rather than failing queries against every other table.
- GCS calls are capped at 30s per ingest; set `BIGQUERY_EMULATOR_GCS_TIMEOUT`
  (a Go duration, e.g. `2m`) to change that.
