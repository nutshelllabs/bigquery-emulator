"""End-to-end check of hive partitioned external tables against a local emulator.

Requires a running fake GCS server and emulator; see README.md.

    pip install google-cloud-bigquery google-cloud-storage
    make gcs/up
    make emulator/run   # in another shell
    make run
"""

import datetime
import os
import sys

from google.api_core.client_options import ClientOptions
from google.auth.credentials import AnonymousCredentials
from google.cloud import bigquery, storage

PROJECT = os.environ.get("BIGQUERY_PROJECT", "test")
DATASET = os.environ.get("BIGQUERY_DATASET", "hive")
BQ_HOST = os.environ.get("BIGQUERY_EMULATOR_HOST", "http://localhost:9050")
GCS_HOST = os.environ.get("STORAGE_EMULATOR_HOST", "http://localhost:4443")
BUCKET = os.environ.get("HIVE_BUCKET", "hive-demo")


def bq_client() -> bigquery.Client:
    return bigquery.Client(
        project=PROJECT,
        credentials=AnonymousCredentials(),
        client_options=ClientOptions(api_endpoint=BQ_HOST),
    )


def gcs_client() -> storage.Client:
    return storage.Client(
        project=PROJECT,
        credentials=AnonymousCredentials(),
        client_options=ClientOptions(api_endpoint=GCS_HOST),
    )


def _events_external_config() -> bigquery.ExternalConfig:
    config = bigquery.ExternalConfig("NEWLINE_DELIMITED_JSON")
    config.source_uris = [f"gs://{BUCKET}/events/*"]
    config.hive_partitioning = bigquery.HivePartitioningOptions()
    config.hive_partitioning.mode = "AUTO"
    config.hive_partitioning.source_uri_prefix = f"gs://{BUCKET}/events"
    return config


def create_events_table(client: bigquery.Client) -> None:
    """NEWLINE_DELIMITED_JSON partitioned by dt (DATE) and country (STRING)."""
    table = bigquery.Table(f"{PROJECT}.{DATASET}.events")
    # dt and country are partition keys: BigQuery infers them from the object
    # paths and appends them to the schema, so they must not be declared here.
    table.schema = [
        bigquery.SchemaField("event_id", "INTEGER"),
        bigquery.SchemaField("name", "STRING"),
    ]
    table.external_data_configuration = _events_external_config()
    client.create_table(table, exists_ok=True)


def create_metrics_table(client: bigquery.Client) -> None:
    """Headerless CSV partitioned by dt (DATE) and region (STRING).

    The file holds only metric_id, metric_name and value; dt and region come
    from the object path.
    """
    table = bigquery.Table(f"{PROJECT}.{DATASET}.metrics")
    table.schema = [
        bigquery.SchemaField("metric_id", "INTEGER"),
        bigquery.SchemaField("metric_name", "STRING"),
        bigquery.SchemaField("value", "FLOAT"),
    ]
    config = bigquery.ExternalConfig("CSV")
    config.source_uris = [f"gs://{BUCKET}/metrics/*"]
    config.options.field_delimiter = ","
    config.hive_partitioning = bigquery.HivePartitioningOptions()
    config.hive_partitioning.mode = "AUTO"
    config.hive_partitioning.source_uri_prefix = f"gs://{BUCKET}/metrics"
    table.external_data_configuration = config
    client.create_table(table, exists_ok=True)


def rows(client: bigquery.Client, query: str) -> list[dict]:
    return [dict(row) for row in client.query(query).result()]


def check(label: str, got, want) -> bool:
    ok = got == want
    print(f"{'PASS' if ok else 'FAIL'}  {label}")
    if not ok:
        print(f"      want: {want}")
        print(f"      got:  {got}")
    return ok


def main() -> int:
    client = bq_client()
    client.create_dataset(DATASET, exists_ok=True)
    create_events_table(client)
    create_metrics_table(client)

    passed = True

    passed &= check(
        "JSON partitions are read from the object path",
        rows(
            client,
            f"SELECT dt, country, COUNT(*) AS n FROM `{DATASET}.events` "
            "GROUP BY dt, country ORDER BY dt, country",
        ),
        [
            {"dt": datetime.date(2024, 1, 1), "country": "JP", "n": 1},
            {"dt": datetime.date(2024, 1, 1), "country": "US", "n": 2},
            {"dt": datetime.date(2024, 1, 2), "country": "US", "n": 1},
        ],
    )

    passed &= check(
        "partition columns are usable as query predicates",
        rows(
            client,
            f"SELECT event_id FROM `{DATASET}.events` "
            "WHERE dt = DATE '2024-01-02' ORDER BY event_id",
        ),
        [{"event_id": 4}],
    )

    # A headerless CSV must keep every row: the first line is data, not a header.
    passed &= check(
        "headerless CSV keeps every row",
        rows(
            client,
            f"SELECT metric_id, metric_name, value, region FROM `{DATASET}.metrics` "
            "ORDER BY metric_id",
        ),
        [
            {"metric_id": 1, "metric_name": "cpu", "value": 0.42, "region": "eu"},
            {"metric_id": 2, "metric_name": "mem", "value": 0.81, "region": "eu"},
            {"metric_id": 3, "metric_name": "cpu", "value": 0.15, "region": "us"},
        ],
    )

    # Declaring a partition key is what Cloud BigQuery rejects.
    rejected = bigquery.Table(f"{PROJECT}.{DATASET}.events_bad")
    rejected.schema = [
        bigquery.SchemaField("event_id", "INTEGER"),
        bigquery.SchemaField("dt", "DATE"),
    ]
    rejected.external_data_configuration = _events_external_config()
    try:
        client.create_table(rejected)
        declined = ""
    except Exception as exc:  # noqa: BLE001 - the message is the assertion
        declined = str(exc)
    passed &= check(
        "declaring a partition column is rejected",
        "must not be declared in the table schema" in declined,
        True,
    )

    # New objects are picked up on the next query, without recreating the table.
    bucket = gcs_client().bucket(BUCKET)
    bucket.blob("events/dt=2024-01-03/country=DE/part-000.jsonl").upload_from_string(
        '{"event_id": 5, "name": "signup"}\n'
    )

    passed &= check(
        "objects added after creation are ingested on the next query",
        rows(
            client,
            f"SELECT event_id, country FROM `{DATASET}.events` "
            "WHERE dt = DATE '2024-01-03'",
        ),
        [{"event_id": 5, "country": "DE"}],
    )

    passed &= check(
        "re-querying does not double-ingest",
        rows(client, f"SELECT COUNT(*) AS n FROM `{DATASET}.events`"),
        [{"n": 5}],
    )
    passed &= check(
        "re-querying still does not double-ingest",
        rows(client, f"SELECT COUNT(*) AS n FROM `{DATASET}.events`"),
        [{"n": 5}],
    )

    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
