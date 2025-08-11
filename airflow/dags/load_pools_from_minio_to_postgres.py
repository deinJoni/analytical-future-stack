from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from io import BytesIO
from typing import Any, Dict, Iterable, List, Tuple

import psycopg2
from minio import Minio

from airflow import DAG
from airflow.models.baseoperator import chain
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.datasets import Dataset


def _get_minio_client() -> Minio:
    endpoint = os.getenv("MINIO_ENDPOINT", "minio:9000")
    access_key = os.getenv("MINIO_ACCESS_KEY") or os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_SECRET_KEY") or os.getenv("MINIO_ROOT_PASSWORD")
    if not access_key or not secret_key:
        raise RuntimeError("MinIO credentials are not set.")
    return Minio(
        endpoint,
        access_key=access_key,
        secret_key=secret_key,
        secure=False if endpoint.startswith("minio:") or ":9000" in endpoint else True,
    )


def _list_latest_object(bucket: str, prefix: str) -> str:
    client = _get_minio_client()
    objects = list(client.list_objects(bucket_name=bucket, prefix=prefix, recursive=True))
    if not objects:
        raise FileNotFoundError(f"No objects found under s3://{bucket}/{prefix}")
    latest = max(objects, key=lambda o: o.last_modified)
    return latest.object_name


def _download_object(bucket: str, object_name: str) -> bytes:
    client = _get_minio_client()
    resp = client.get_object(bucket, object_name)
    try:
        data = resp.read()
    finally:
        resp.close()
        resp.release_conn()
    return data


def _ensure_table(conn) -> None:
    # No-op: table is managed by dbt now
    return None


def _connect_postgres():
    return psycopg2.connect(
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
    )


def _transform_rows(pools: List[Dict[str, Any]]) -> List[Tuple[Any, ...]]:
    rows: List[Tuple[Any, ...]] = []
    for p in pools:
        created_ts = p.get("createdAtTimestamp")
        created_at = None
        if created_ts is not None:
            try:
                created_at = datetime.fromtimestamp(int(created_ts), tz=timezone.utc)
            except Exception:
                created_at = None
        rows.append(
            (
                p.get("id"),
                (p.get("token0") or {}).get("symbol"),
                (p.get("token0") or {}).get("id"),
                (p.get("token1") or {}).get("symbol"),
                (p.get("token1") or {}).get("id"),
                p.get("feeTier"),
                created_at,
            )
        )
    return rows


def _upsert_rows(conn, rows: Iterable[Tuple[Any, ...]]):
    if not rows:
        return
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO public.pools (
                pool_id, token0_symbol, token0_address, token1_symbol, token1_address, fee_tier, created_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (pool_id) DO UPDATE SET
                token0_symbol = EXCLUDED.token0_symbol,
                token0_address = EXCLUDED.token0_address,
                token1_symbol = EXCLUDED.token1_symbol,
                token1_address = EXCLUDED.token1_address,
                fee_tier = EXCLUDED.fee_tier,
                created_at = EXCLUDED.created_at
            """,
            list(rows),
        )
    conn.commit()


def load_latest_from_minio_to_postgres_callable(**context):
    bucket = os.getenv("MINIO_BUCKET", "thegraph")
    prefix = os.getenv("MINIO_PREFIX", "pools/")
    object_name = _list_latest_object(bucket, prefix)
    raw = _download_object(bucket, object_name)
    pools = json.loads(raw.decode("utf-8"))

    conn = _connect_postgres()
    try:
        _ensure_table(conn)
        rows = _transform_rows(pools)
        _upsert_rows(conn, rows)
    finally:
        conn.close()


MINIO_DATASET = Dataset("s3://thegraph/pools")


with DAG(
    dag_id="load_pools_from_minio_to_postgres",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=[MINIO_DATASET],
    catchup=False,
    tags=["minio", "postgres"],
) as dag:
    write_dbt_profiles = BashOperator(
        task_id="write_dbt_profiles",
        bash_command=r'''
set -euo pipefail
cat > /opt/dbt/profiles.yml <<EOF
default:
  target: dev
  outputs:
    dev:
      type: postgres
      host: ${POSTGRES_HOST:-postgres}
      user: ${POSTGRES_USER}
      password: ${POSTGRES_PASSWORD}
      port: ${POSTGRES_PORT:-5432}
      dbname: ${POSTGRES_DB}
      schema: public
      threads: 4
EOF
''',
    )

    dbt_create_pools = BashOperator(
        task_id="dbt_create_pools",
        bash_command="cd /opt/dbt && DBT_PROFILES_DIR=/opt/dbt dbt run -s pools",
    )
    load_latest = PythonOperator(
        task_id="load_latest_from_minio_to_postgres",
        python_callable=load_latest_from_minio_to_postgres_callable,
    )

    chain(write_dbt_profiles, dbt_create_pools, load_latest)


