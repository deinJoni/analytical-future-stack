"""
POC DAG: Load latest pool data and queries from MinIO to Silver Layer
"""

import os
import json
import codecs
from datetime import datetime, timezone
from typing import Any, Dict, List
import logging

from airflow import DAG
from airflow.decorators import task

# Optional LLM import - will be imported only if needed
try:
    from langchain_openai import ChatOpenAI
    LLM_AVAILABLE = True
except ImportError:
    LLM_AVAILABLE = False
    logging.warning("langchain_openai not available, LLM features will be disabled")

# Simplified POC - no LLM needed


def _get_minio_client():
    """Get MinIO client."""
    from minio import Minio
    return Minio(
        endpoint="minio:9000",
        access_key="minioadmin",
        secret_key="minioadmin",
        secure=False
    )


def _download_json_from_minio(bucket: str, object_name: str) -> Dict[str, Any]:
    """Download JSON from MinIO."""
    client = _get_minio_client()
    resp = client.get_object(bucket_name=bucket, object_name=object_name)
    content = resp.read().decode("utf-8")
    resp.close()
    resp.release_conn()
    return json.loads(content)


def _download_text_from_minio(bucket: str, object_name: str) -> str:
    """Download text file from MinIO."""
    client = _get_minio_client()
    resp = client.get_object(bucket_name=bucket, object_name=object_name)
    content = resp.read().decode("utf-8")
    resp.close()
    resp.release_conn()
    return content


def _decode_graphql_query(query_text: str) -> str:
    """Clean up GraphQL query string."""
    if not query_text:
        return query_text

    # Only decode if it contains escaped newlines
    if '\\n' in query_text:
        return codecs.decode(query_text, 'unicode_escape')
    return query_text


def _pg_query(sql: str, params: List[Any] = None) -> List[Dict[str, Any]]:
    """Query the Postgres database."""
    import psycopg2
    conn = psycopg2.connect(
        dbname=os.getenv("POSTGRES_DB_WAREHOUSE"),
        user=os.getenv("POSTGRES_USER_WAREHOUSE"),
        password=os.getenv("POSTGRES_PASSWORD_WAREHOUSE"),
        host=os.getenv("POSTGRES_HOST", "postgres-datawarehouse"),
        port=int(os.getenv("POSTGRES_PORT_WAREHOUSE", "5432")),
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params or [])
            if cur.description:  # Only if query returns data
                cols = [d[0] for d in cur.description]
                return [dict(zip(cols, r)) for r in cur.fetchall()]
            else:
                conn.commit()
                return []
    finally:
        conn.close()


@task
def discover_files(**context) -> List[Dict[str, Any]]:
    """Discover latest data and query files from MinIO."""
    client = _get_minio_client()
    objects = list(client.list_objects(bucket_name="thegraph", prefix="pools/", recursive=True))

    # Filter for data JSON and query GraphQL files
    data_objects = [
        obj for obj in objects
        if obj.object_name.endswith('.json') and '/data/' in obj.object_name
    ]
    query_objects = [
        obj for obj in objects
        if obj.object_name.endswith('.graphql') and '/query/' in obj.object_name
    ]

    # Group by provider
    provider_files = {}
    for obj in data_objects:
        path_parts = obj.object_name.split('/')
        if len(path_parts) >= 3:
            provider_code = path_parts[2]
            if provider_code not in provider_files:
                provider_files[provider_code] = {"data": [], "query": []}
            provider_files[provider_code]["data"].append(obj)

    for obj in query_objects:
        path_parts = obj.object_name.split('/')
        if len(path_parts) >= 3:
            provider_code = path_parts[2]
            if provider_code in provider_files:
                provider_files[provider_code]["query"].append(obj)

    # Build file info list with latest files per provider
    file_info_list = []
    for provider_code, files in provider_files.items():
        # Get latest data file
        data_files = files["data"]
        data_files.sort(key=lambda x: x.last_modified, reverse=True)
        latest_data = data_files[0]

        # Get latest query file (or None if no queries)
        latest_query = None
        if files["query"]:
            query_files = files["query"]
            query_files.sort(key=lambda x: x.last_modified, reverse=True)
            latest_query = query_files[0]

        file_info_list.append({
            "data_object_name": latest_data.object_name,
            "query_object_name": latest_query.object_name if latest_query else None,
            "provider_code": provider_code,
            "bucket": "thegraph"
        })

    return file_info_list


@task
def load_file_data(file_info: Dict[str, Any]) -> Dict[str, Any]:
    """Load data and query from MinIO files."""
    try:
        # Load data
        json_data = _download_json_from_minio(file_info["bucket"], file_info["data_object_name"])

        # Load query if available
        query_data = None
        if file_info.get("query_object_name"):
            raw_query = _download_text_from_minio(file_info["bucket"], file_info["query_object_name"])
            query_data = _decode_graphql_query(raw_query)

        return {
            "data_object_name": file_info["data_object_name"],
            "query_object_name": file_info.get("query_object_name"),
            "provider_code": file_info["provider_code"],
            "data": json_data,
            "query": query_data,
            "pools_count": len(json_data.get('pools_all', [])),
            "tokens_count": len(json_data.get('tokens_all', [])),
            "success": True
        }
    except Exception as e:
        return {
            "data_object_name": file_info["data_object_name"],
            "query_object_name": file_info.get("query_object_name"),
            "provider_code": file_info["provider_code"],
            "data": None,
            "query": None,
            "pools_count": 0,
            "tokens_count": 0,
            "success": False,
            "error": str(e)
        }


def _get_data_sample(data: Dict[str, Any]) -> Dict[str, Any]:
    """Extract a representative sample from any data structure."""
    sample = {}

    def traverse_and_sample(obj, path=""):
        if isinstance(obj, dict):
            for key, value in obj.items():
                current_path = f"{path}.{key}" if path else key
                if isinstance(value, list) and len(value) > 0:
                    # Take first 2 items from arrays
                    sample[current_path] = value[:2]
                elif isinstance(value, dict):
                    traverse_and_sample(value, current_path)
                else:
                    sample[current_path] = value

    traverse_and_sample(data)
    return sample



def _analyze_data_with_llm(data: Dict[str, Any], query: str, provider_code: str) -> Dict[str, Any]:
    """Use LLM to dynamically analyze ANY data structure and create field mapping."""
    try:
        llm = ChatOpenAI(model="gpt-5", temperature=0.1)

        # Get a representative sample from the actual data structure
        data_sample = _get_data_sample(data)

        prompt = f"""
        Analyze this GraphQL response data and create a dynamic mapping to extract fields for our database schema.

        GRAPHQL QUERY:
        {query}

        ACTUAL DATA STRUCTURE SAMPLE:
        {json.dumps(data_sample, indent=2)}

        TARGET DATABASE TABLES:
        1. pools_all: network_id, protocol_code, protocol_name, subgraph_id, pool_address, created_at
        2. pool_tokens_all: network_id, protocol_code, protocol_name, pool_address, token_address, token_symbol, token_name, position_index, created_at
        3. tokens_all: network_id, token_address, token_symbol, token_name, ingested_at

        TASK: Analyze the data structure and return a mapping configuration that tells us:
        - How to find the pools data array (pools_array_path)
        - How to find the tokens data array (tokens_array_path)
        - How to find subgraph_id (subgraph_id_path)
        - Field names for extracting each piece of data

        Return JSON format:
        {{
          "data_structure": {{
            "pools_array_path": "data.pools_all",
            "tokens_array_path": "data.tokens_all",
            "subgraph_id_path": "data._meta.deployment"
          }},
          "field_mappings": {{
            "pools": {{
              "pool_address": "pool_address",
              "created_at": "created_at"
            }},
            "pool_tokens": {{
              "tokens_array": "pool_tokens_all",
              "token_address": "token_address",
              "token_symbol": "token_symbol",
              "token_name": "token_name"
            }},
            "tokens": {{
              "token_address": "token_address",
              "token_symbol": "token_symbol",
              "token_name": "token_name"
            }}
          }}
        }}

        IMPORTANT: Analyze the actual structure provided and map fields accordingly.
        """

        response = llm.invoke(prompt)
        mapping_config = json.loads(response.content.strip())

        logging.info(f"[{provider_code}] LLM generated dynamic mapping: {json.dumps(mapping_config, indent=2)}")
        return mapping_config

    except Exception as e:
        logging.warning(f"[{provider_code}] LLM mapping failed ({e})")

def _extract_nested_data(data: Dict[str, Any], path: str) -> Any:
    """Extract nested data using dot notation path from LLM mapping."""
    if not path or path == "null":
        return None

    keys = path.split('.')
    current = data

    try:
        for key in keys:
            if isinstance(current, dict) and key in current:
                current = current[key]
            elif isinstance(current, list) and key.isdigit():
                current = current[int(key)]
            else:
                return None
        return current
    except (KeyError, IndexError, ValueError):
        return None

@task
def process_and_store_data(loaded_data: Dict[str, Any]) -> Dict[str, Any]:
    """Process loaded data and store to silver layer tables using LLM-derived mapping."""
    provider_code = loaded_data["provider_code"]
    data = loaded_data["data"]
    query = loaded_data["query"]

    if not data:
        logging.warning(f"[{provider_code}] No data to process")
        return {
            "provider_code": provider_code,
            "pools_stored": 0,
            "pool_tokens_stored": 0,
            "tokens_stored": 0,
            "success": False,
            "error": "No data to process"
        }

    try:
        # Debug: Check what data we actually have
        logging.info(f"[{provider_code}] Data keys: {list(data.keys()) if data else 'NO DATA'}")
        if data:
            for key, value in data.items():
                if isinstance(value, list):
                    logging.info(f"[{provider_code}] {key}: {len(value)} items")
                    if value and len(value) > 0:
                        logging.info(f"[{provider_code}] First {key} item keys: {list(value[0].keys()) if isinstance(value[0], dict) else type(value[0])}")
                else:
                    logging.info(f"[{provider_code}] {key}: {type(value)}")

        # Get dynamic field mapping using LLM
        mapping = _analyze_data_with_llm(data, query, provider_code)

        # Extract data using dynamic mapping paths
        data_structure = mapping.get('data_structure', {})
        field_mappings = mapping.get('field_mappings', {})

        # Extract arrays and metadata using the dynamic paths
        pools_data = _extract_nested_data(data, data_structure.get('pools_array_path', 'pools_all'))
        tokens_data = _extract_nested_data(data, data_structure.get('tokens_array_path', 'tokens_all'))
        subgraph_id = _extract_nested_data(data, data_structure.get('subgraph_id_path', '_meta.deployment'))

        logging.info(f"[{provider_code}] Found {len(pools_data)} pools, {len(tokens_data)} tokens, subgraph: {subgraph_id}")

        # Store data using dynamic mappings
        pools_stored = _store_pools_dynamic(pools_data, field_mappings.get('pools', {}), provider_code, subgraph_id)
        pool_tokens_stored = _store_pool_tokens_dynamic(data, pools_data, field_mappings.get('pool_tokens', {}), provider_code)
        tokens_stored = _store_tokens_dynamic(tokens_data, field_mappings.get('tokens', {}), provider_code)

        return {
            "provider_code": provider_code,
            "pools_stored": pools_stored,
            "pool_tokens_stored": pool_tokens_stored,
            "tokens_stored": tokens_stored,
            "success": True
        }

    except Exception as e:
        logging.error(f"[{provider_code}] Error processing data: {e}")
        return {
            "provider_code": provider_code,
            "pools_stored": 0,
            "pool_tokens_stored": 0,
            "tokens_stored": 0,
            "success": False,
            "error": str(e)
        }

def _store_pools_dynamic(pools_data: List[Dict], field_mapping: Dict, provider_code: str, subgraph_id: str = None) -> int:
    """Store pools data using dynamic field mapping."""
    if not pools_data:
        logging.info(f"[{provider_code}] No pools data to store")
        return 0

    stored_count = 0

    for pool in pools_data:
        try:
            # Extract values using dynamic field mapping
            pool_address_field = field_mapping.get('pool_address', 'pool_address')
            created_at_field = field_mapping.get('created_at', 'created_at')

            record = {
                'network_id': 1,
                'protocol_code': provider_code,
                'protocol_name': provider_code.title(),
                'subgraph_id': subgraph_id,
                'pool_address': pool.get(pool_address_field) or pool.get('id') or pool.get('address'),
                'created_at': pool.get(created_at_field) or pool.get('createdAt') or pool.get('timestamp')
            }

            # Insert into database
            sql = """
            INSERT INTO public_silver.pools_all (network_id, protocol_code, protocol_name, subgraph_id, pool_address, created_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (network_id, pool_address) DO UPDATE SET
                protocol_code = EXCLUDED.protocol_code,
                protocol_name = EXCLUDED.protocol_name,
                subgraph_id = EXCLUDED.subgraph_id,
                created_at = EXCLUDED.created_at
            """

            params = [
                record['network_id'],
                record['protocol_code'],
                record['protocol_name'],
                record['subgraph_id'],
                record['pool_address'],
                record['created_at']
            ]

            _pg_query(sql, params)
            stored_count += 1

        except Exception as e:
            logging.error(f"[{provider_code}] Error storing pool: {e}")

    logging.info(f"[{provider_code}] Stored {stored_count} pools")
    return stored_count


def _store_pool_tokens_dynamic(data: Dict[str, Any], pools_data: List[Dict], field_mapping: Dict, provider_code: str) -> int:
    """Store pool tokens data using dynamic field mapping."""
    tokens_array_field = field_mapping.get('tokens_array', 'pool_tokens_all')
    token_address_field = field_mapping.get('token_address', 'token_address')
    token_symbol_field = field_mapping.get('token_symbol', 'token_symbol')
    token_name_field = field_mapping.get('token_name', 'token_name')

    stored_count = 0

    # Extract tokens from pools using dynamic field mapping
    for pool in pools_data:
        pool_address = pool.get('pool_address') or pool.get('id') or pool.get('address')
        tokens = pool.get(tokens_array_field, [])

        for i, token in enumerate(tokens):
            try:
                record = {
                    'network_id': 1,
                    'protocol_code': provider_code,
                    'protocol_name': provider_code.title(),
                    'pool_address': pool_address,
                    'token_address': token.get(token_address_field) or token.get('address') or token.get('id'),
                    'token_symbol': token.get(token_symbol_field) or token.get('symbol'),
                    'token_name': token.get(token_name_field) or token.get('name'),
                    'position_index': i,
                    'created_at': None
                }

                # Insert into database
                sql = """
                INSERT INTO public_silver.pool_tokens_all (network_id, protocol_code, protocol_name, pool_address, token_address, token_symbol, token_name, position_index, created_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (network_id, pool_address, token_address) DO UPDATE SET
                    protocol_code = EXCLUDED.protocol_code,
                    protocol_name = EXCLUDED.protocol_name,
                    token_symbol = EXCLUDED.token_symbol,
                    token_name = EXCLUDED.token_name,
                    position_index = EXCLUDED.position_index,
                    created_at = EXCLUDED.created_at
                """

                params = [
                    record['network_id'],
                    record['protocol_code'],
                    record['protocol_name'],
                    record['pool_address'],
                    record['token_address'],
                    record['token_symbol'],
                    record['token_name'],
                    record['position_index'],
                    record['created_at']
                ]

                _pg_query(sql, params)
                stored_count += 1

            except Exception as e:
                logging.error(f"[{provider_code}] Error storing pool token: {e}")

    logging.info(f"[{provider_code}] Stored {stored_count} pool tokens")
    return stored_count


def _store_tokens_dynamic(tokens_data: List[Dict], field_mapping: Dict, provider_code: str) -> int:
    """Store tokens data using dynamic field mapping."""
    if not tokens_data:
        logging.info(f"[{provider_code}] No tokens data to store")
        return 0

    token_address_field = field_mapping.get('token_address', 'token_address')
    token_symbol_field = field_mapping.get('token_symbol', 'token_symbol')
    token_name_field = field_mapping.get('token_name', 'token_name')

    stored_count = 0

    for token in tokens_data:
        try:
            record = {
                'network_id': 1,
                'token_address': token.get(token_address_field) or token.get('address') or token.get('id'),
                'token_symbol': token.get(token_symbol_field) or token.get('symbol'),
                'token_name': token.get(token_name_field) or token.get('name'),
                'ingested_at': 'NOW()'
            }

            # Insert into database
            sql = """
            INSERT INTO public_silver.tokens_all (network_id, token_address, token_symbol, token_name, ingested_at)
            VALUES (%s, %s, %s, %s, NOW())
            ON CONFLICT (network_id, token_address) DO UPDATE SET
                token_symbol = EXCLUDED.token_symbol,
                token_name = EXCLUDED.token_name,
                ingested_at = NOW()
            """

            params = [
                record['network_id'],
                record['token_address'],
                record['token_symbol'],
                record['token_name']
            ]

            _pg_query(sql, params)
            stored_count += 1

        except Exception as e:
            logging.error(f"[{provider_code}] Error storing token: {e}")

    logging.info(f"[{provider_code}] Stored {stored_count} tokens")
    return stored_count

@task
def summarize_loading(loading_results: List[Dict[str, Any]], storage_results: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Summarize loading and storage results."""
    total_files = len(loading_results)
    successful_files = sum(1 for r in loading_results if r.get("success", False))
    total_pools = sum(r.get("pools_count", 0) for r in loading_results)
    total_tokens = sum(r.get("tokens_count", 0) for r in loading_results)

    # Count files with queries
    files_with_queries = sum(1 for r in loading_results if r.get("query") is not None)

    # Storage summary from processing task
    successful_storages = sum(1 for r in storage_results if r.get("success", False))
    total_pools_stored = sum(r.get("pools_stored", 0) for r in storage_results)
    total_tokens_stored = sum(r.get("tokens_stored", 0) for r in storage_results)
    total_pool_tokens_stored = sum(r.get("pool_tokens_stored", 0) for r in storage_results)

    return {
        "total_files": total_files,
        "successful_files": successful_files,
        "files_with_queries": files_with_queries,
        "total_pools_loaded": total_pools,
        "total_tokens_loaded": total_tokens,
        "successful_storages": successful_storages,
        "total_pools_stored": total_pools_stored,
        "total_tokens_stored": total_tokens_stored,
        "total_pool_tokens_stored": total_pool_tokens_stored,
        "total_records_stored": total_pools_stored + total_tokens_stored + total_pool_tokens_stored
    }


# DAG Definition
with DAG(
    dag_id="minio_pools_to_silver",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
    tags=["minio", "poc", "silver"],
    description="POC: Load latest pool data from MinIO and store to silver layer",
) as dag:

    discover_files = discover_files()
    load_files = load_file_data.expand(file_info=discover_files)
    store_data = process_and_store_data.expand(loaded_data=load_files)
    summarize_loading_task = summarize_loading(loading_results=load_files, storage_results=store_data)

    discover_files >> load_files >> store_data >> summarize_loading_task
