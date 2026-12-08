"""Neon (schemat source) -> BigQuery (dataset landing)."""
import json
import os
from contextlib import closing

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from google.oauth2 import service_account

# Kolejność rodziców i dzieci zgodna z kluczami obcymi w Neon.
TABLES = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
}
# Typy PostgreSQL z DDL źródła. Jawny schemat obsługuje też puste tabele.
BQ_TYPES = {23: "INTEGER", 25: "STRING", 16: "BOOLEAN", 1700: "NUMERIC",
            1082: "DATE", 1114: "DATETIME", 1184: "TIMESTAMP"}


def extract_from_neon(cursor, client, target, location, table, key, mode):
    # table i key pochodzą wyłącznie ze stałej TABLES.
    query = f'SELECT s.* FROM source."{table}" AS s'
    exists = False
    if mode == "incremental":
        try:
            client.get_table(target)
            exists = True
        except NotFound:
            pass  # Pierwsze ładowanie tej tabeli.
    if exists:
        # Osobny znacznik dla każdego klucza. Ponowienie po udanym zapisie
        # nie dopisze ponownie już załadowanej wersji.
        marks = client.query(
            f"SELECT {key}, MAX(updated_at) FROM `{target}` GROUP BY {key}",
            location=location,
        ).result()
        cursor.execute("TRUNCATE loaded_versions")
        execute_values(cursor, "INSERT INTO loaded_versions VALUES %s",
                       ((row[0], row[1]) for row in marks), page_size=2000)
        query += (f' LEFT JOIN loaded_versions v ON v.id = s."{key}"'
                  ' WHERE v.id IS NULL OR s.updated_at > v.updated_at')

    cursor.execute(query)
    schema = [bigquery.SchemaField(col.name, BQ_TYPES[col.type_code])
              for col in cursor.description]
    frame = pd.DataFrame.from_records(cursor.fetchall(), columns=[c.name for c in schema])
    return frame, schema, exists


def load_to_bigquery(client, frame, schema, target, location, mode):
    disposition = "WRITE_TRUNCATE" if mode == "full_refresh" else "WRITE_APPEND"
    config = bigquery.LoadJobConfig(schema=schema, write_disposition=disposition)
    job = client.load_table_from_dataframe(frame, target, job_config=config, location=location)
    job.result()
    return job.output_rows


def main():
    mode = os.getenv("LOAD_MODE", "incremental")
    if mode not in {"full_refresh", "incremental"}:
        raise ValueError(f"Nieznany LOAD_MODE: {mode}")
    credentials = service_account.Credentials.from_service_account_info(
        json.loads(os.environ["GCP_SA_KEY"]))
    project = os.environ["BQ_PROJECT_ID"]
    with bigquery.Client(project=project, credentials=credentials) as client:
        dataset = client.get_dataset(client.dataset(os.environ["BQ_DATASET"]))
        with closing(psycopg2.connect(os.environ["NEON_CONNECTION_STRING"])) as conn:
            with conn, conn.cursor() as cursor:
                cursor.execute("CREATE TEMP TABLE loaded_versions "
                               "(id INTEGER PRIMARY KEY, updated_at TIMESTAMPTZ) ON COMMIT DROP")
                for table, key in TABLES.items():
                    target = f"{project}.{dataset.dataset_id}.{table}"
                    frame, schema, exists = extract_from_neon(
                        cursor, client, target, dataset.location, table, key, mode)
                    count = 0
                    if not frame.empty or not exists:
                        count = load_to_bigquery(client, frame, schema, target, dataset.location, mode)
                    print(f"source.{table} -> {target} | {mode} | zapisano: {count}", flush=True)


if __name__ == "__main__":
    main()
