from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, List

from airflow import DAG
from airflow.decorators import task
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator
import logging


def _get_minio_client() -> Any:
    from minio import Minio  # defer heavy import until runtime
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


def _list_all_protocols(bucket: str) -> List[str]:
    """List all protocol names (top-level directories) in the bucket."""
    client = _get_minio_client()
    objects = list(client.list_objects(bucket_name=bucket, prefix="", recursive=False))
    
    protocols = set()
    for obj in objects:
        # Extract protocol name from object path (first directory level)
        parts = obj.object_name.split('/')
        if len(parts) >= 1:
            protocols.add(parts[0])
    
    return sorted(list(protocols))


def _get_latest_entry_for_protocol(bucket: str, protocol: str) -> Dict[str, Any]:
    """Get the latest entry for a specific protocol."""
    client = _get_minio_client()
    
    # List all objects for this protocol
    objects = list(client.list_objects(bucket_name=bucket, prefix=f"{protocol}/", recursive=True))
    
    if not objects:
        return {"protocol": protocol, "error": "No data found"}
    
    # Find the latest object that contains data.json
    data_objects = [obj for obj in objects if obj.object_name.endswith('/data/data.json')]
    
    if not data_objects:
        return {"protocol": protocol, "error": "No data.json files found"}
    
    # Get the latest data object
    latest_obj = max(data_objects, key=lambda o: o.last_modified)
    
    # Extract timestamp from path
    # Path format: protocol/timestamp/data/data.json
    path_parts = latest_obj.object_name.split('/')
    timestamp = path_parts[1] if len(path_parts) >= 2 else "unknown"
    
    # Download the data
    try:
        raw_data = _download_object(bucket, latest_obj.object_name)
        json_data = json.loads(raw_data.decode("utf-8"))
        
        return {
            "protocol": protocol,
            "timestamp": timestamp,
            "last_modified": latest_obj.last_modified.isoformat(),
            "object_name": latest_obj.object_name,
            "data": json_data
        }
    except Exception as e:
        return {
            "protocol": protocol,
            "timestamp": timestamp,
            "error": str(e)
        }


def _list_all_latest_entries(bucket: str) -> List[Dict[str, Any]]:
    """List all latest entries from all protocols in the bucket."""
    protocols = _list_all_protocols(bucket)
    
    if not protocols:
        return [{"error": "No protocols found in bucket"}]
    
    results = []
    for protocol in protocols:
        logging.info(f"Processing protocol: {protocol}")
        entry = _get_latest_entry_for_protocol(bucket, protocol)
        results.append(entry)
    
    return results


MINIO_DATASET = Dataset(f"s3://{os.getenv('MINIO_BUCKET')}")

with DAG(
    dag_id="minio_pools_to_silver",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=[MINIO_DATASET],
    catchup=False,
    tags=["minio", "postgres"],
) as dag:
    
    start = EmptyOperator(task_id="start")
    
    
    @task
    def load_latest_from_minio():
        """Load the latest data.json file from any protocol directory."""
        bucket = os.getenv("MINIO_BUCKET", "thegraph")
        client = _get_minio_client()

        # Look specifically for data.json files (which contain the actual pool data)
        objects = list(client.list_objects(bucket_name=bucket, prefix="", recursive=True))

        # Filter to only get data.json files
        data_files = [obj for obj in objects if obj.object_name.endswith('/data/data.json')]

        if not data_files:
            raise FileNotFoundError(f"No data.json files found in s3://{bucket}")

        logging.info(f"Found {len(data_files)} data.json files in {bucket}")

        # Find the latest data.json file
        latest = max(data_files, key=lambda o: o.last_modified)
        logging.info(f"Latest data.json: {latest.object_name}")

        # Download and process the latest object
        try:
            raw_data = _download_object(bucket, latest.object_name)

            # Check if data is empty
            if not raw_data:
                raise ValueError(f"Downloaded object {latest.object_name} is empty")

            logging.info(f"Downloaded {len(raw_data)} bytes from {latest.object_name}")

            # Try to decode and parse JSON
            try:
                decoded_data = raw_data.decode("utf-8")
                logging.info(f"Decoded data (first 200 chars): {decoded_data[:200]}...")

                json_data = json.loads(decoded_data)
                logging.info(f"Successfully parsed JSON with {len(json_data)} records")

                return json_data

            except UnicodeDecodeError as e:
                logging.error(f"Failed to decode data as UTF-8: {e}")
                # Try with different encodings
                for encoding in ['utf-8', 'latin-1', 'utf-16']:
                    try:
                        decoded_data = raw_data.decode(encoding)
                        json_data = json.loads(decoded_data)
                        logging.info(f"Successfully parsed JSON using {encoding} encoding")
                        return json_data
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        continue
                raise ValueError(f"Could not decode data with any supported encoding")

        except Exception as e:
            logging.error(f"Failed to process object {latest.object_name}: {e}")
            # Log some debug info about the latest object
            logging.info(f"Object info: size={latest.size}, last_modified={latest.last_modified}")
            raise
    
    
    @task
    def list_all_latest_entries():
        """List all latest entries from all protocols."""
        bucket = os.getenv("MINIO_BUCKET", "thegraph")
        
        # Get all latest entries
        all_entries = _list_all_latest_entries(bucket)
        
        # Log summary
        logging.info(f"Found {len(all_entries)} protocols with latest data:")
        for entry in all_entries:
            if "error" not in entry:
                protocol = entry["protocol"]
                timestamp = entry["timestamp"]
                data_count = len(entry.get("data", []))
                logging.info(f"  {protocol}: {timestamp} ({data_count} records)")
            else:
                logging.warning(f"  {entry['protocol']}: {entry['error']}")
        
        return all_entries
    
    
    @task
    def process_protocol_data(protocol_data: Dict[str, Any]):
        """Process data for a specific protocol (example task)."""
        protocol = protocol_data.get("protocol")
        data = protocol_data.get("data", [])
        
        logging.info(f"Processing {len(data)} records for protocol: {protocol}")
        
        # Add your processing logic here
        # For example, you could save to database, transform data, etc.
        
        return f"Processed {len(data)} records for {protocol}"

    # Complete the DAG flow
    latest_data = load_latest_from_minio()
    all_entries = list_all_latest_entries()

    # Example: process each protocol's latest data
    # Use expand() to create dynamic tasks for each entry
    process_tasks = process_protocol_data.expand(protocol_data=all_entries)

    end = EmptyOperator(task_id="end")

    # Set up dependencies
    start >> [latest_data, all_entries] >> end
    all_entries >> process_tasks >> end

