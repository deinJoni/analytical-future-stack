from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, List

import requests
from io import BytesIO

from airflow import DAG
from airflow.models.baseoperator import chain
from airflow.operators.python import PythonOperator
from airflow.datasets import Dataset


SUBGRAPH_ID = "HMuAwufqZ1YCRmzL2SfHTVkzZovC9VL2UAKhjvRqKiR1"


def _determine_graphql_endpoint() -> str:
    # 1) Explicit override (useful for testing or non-standard endpoints)
    explicit_endpoint = os.getenv("GRAPHQL_ENDPOINT")
    if explicit_endpoint:
        return explicit_endpoint

    # 2) Graph Gateway (preferred for production)
    gateway_api_key = os.getenv("GRAPH_GATEWAY_API_KEY")
    if gateway_api_key:
        # https://gateway.thegraph.com/api/[api-key]/subgraphs/id/<SUBGRAPH_ID>
        return f"https://gateway.thegraph.com/api/{gateway_api_key}/subgraphs/id/{SUBGRAPH_ID}"

    # 3) Graph Studio (fallback for development)
    studio_project_id = os.getenv("GRAPH_STUDIO_PROJECT_ID")
    studio_subgraph_name = os.getenv("GRAPH_STUDIO_SUBGRAPH_NAME")
    studio_version = os.getenv("GRAPH_STUDIO_VERSION")
    if studio_project_id and studio_subgraph_name and studio_version:
        # https://api.studio.thegraph.com/query/<ID>/<SUBGRAPH_NAME>/<VERSION>
        return (
            f"https://api.studio.thegraph.com/query/"
            f"{studio_project_id}/{studio_subgraph_name}/{studio_version}"
        )

    # If we get here, nothing was configured. Fail fast with a clear error.
    raise RuntimeError(
        "GraphQL endpoint not configured. Set one of: GRAPHQL_ENDPOINT, "
        "GRAPH_GATEWAY_API_KEY (preferred), or GRAPH_STUDIO_PROJECT_ID/GRAPH_STUDIO_SUBGRAPH_NAME/GRAPH_STUDIO_VERSION."
    )


def _fetch_pools_from_graph() -> List[Dict[str, Any]]:
    endpoint = _determine_graphql_endpoint()
    query = (
        """
        query Pools {
          pools(
            first: 100
            orderBy: totalValueLockedUSD
            orderDirection: desc
          ) {
            id
            token0 { id symbol name decimals }
            token1 { id symbol name decimals }
            feeTier
            createdAtTimestamp
            totalValueLockedUSD
          }
        }
        """
        .strip()
    )

    headers = {"Content-Type": "application/json"}
    response = requests.post(endpoint, headers=headers, json={"query": query}, timeout=60)
    response.raise_for_status()
    payload = response.json()
    if "errors" in payload:
        raise RuntimeError(f"GraphQL returned errors: {payload['errors']}")
    data = payload.get("data", {})
    pools: List[Dict[str, Any]] = data.get("pools", [])
    return pools


def _upload_to_minio(pools: List[Dict[str, Any]]) -> str:
    from minio import Minio  # defer heavy import until runtime
    from minio.error import S3Error  # defer heavy import until runtime
    endpoint = os.getenv("MINIO_ENDPOINT", "minio:9000")
    access_key = os.getenv("MINIO_ACCESS_KEY") or os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_SECRET_KEY") or os.getenv("MINIO_ROOT_PASSWORD")
    bucket_name = os.getenv("MINIO_BUCKET", "thegraph")

    if not access_key or not secret_key:
        raise RuntimeError("MinIO credentials are not set. Provide MINIO_ACCESS_KEY/SECRET or MINIO_ROOT_USER/PASSWORD.")

    client = Minio(
        endpoint,
        access_key=access_key,
        secret_key=secret_key,
        secure=False if endpoint.startswith("minio:") or ":9000" in endpoint else True,
    )

    try:
        if not client.bucket_exists(bucket_name):
            client.make_bucket(bucket_name)
    except S3Error as err:
        # Race conditions or permissions may cause bucket_exists to fail
        if err.code != "BucketAlreadyOwnedByYou":
            raise

    now = datetime.now(timezone.utc)
    date_prefix = now.strftime("date=%Y-%m-%d")
    object_name = f"pools/{date_prefix}/pools-{now.strftime('%Y%m%dT%H%M%SZ')}.json"
    data_bytes = json.dumps(pools, separators=(",", ":")).encode("utf-8")

    client.put_object(
        bucket_name=bucket_name,
        object_name=object_name,
        data=BytesIO(data_bytes),
        length=len(data_bytes),
        content_type="application/json",
    )

    return f"s3://{bucket_name}/{object_name}"


def fetch_and_store_callable(**context):
    pools = _fetch_pools_from_graph()
    uri = _upload_to_minio(pools)
    context["ti"].xcom_push(key="minio_uri", value=uri)


MINIO_DATASET = Dataset("s3://thegraph/pools")


with DAG(
    dag_id="fetch_pools_to_minio",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
    tags=["thegraph", "minio"],
) as dag:
    fetch_and_store = PythonOperator(
        task_id="fetch_and_store",
        python_callable=fetch_and_store_callable,
        outlets=[MINIO_DATASET],
    )

    chain(fetch_and_store)


