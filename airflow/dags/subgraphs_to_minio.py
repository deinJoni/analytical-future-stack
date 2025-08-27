from __future__ import annotations
import os, json, time, requests
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import logging
from io import BytesIO

from minio import Minio
from minio.error import S3Error

# Airflow
from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator
from airflow.datasets import Dataset

USE_LLM = bool(os.getenv("OPENAI_API_KEY"))

def _pg_query(sql: str) -> List[Dict[str,Any]]:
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
            cur.execute(sql)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]
    finally:
        conn.close()
def _graphql_post(url: str, query: str, variables: Optional[Dict[str, Any]]=None, headers: Optional[Dict[str,str]]=None) -> Dict[str, Any]:
    h = {"Content-Type": "application/json"}
    if headers: h.update(headers)
    r = requests.post(url, json={"query": query, "variables": variables or {}}, headers=h, timeout=90)
    r.raise_for_status()
    data = r.json()
    if "errors" in data:
        raise RuntimeError(f"GraphQL errors: {data['errors']}")
    return data["data"]

def _determine_graphql_endpoint(subgraph_id: str) -> str:
    gateway_api_key = os.getenv("GRAPH_GATEWAY_API_KEY")
    if gateway_api_key:
        # https://gateway.thegraph.com/api/[api-key]/subgraphs/id/<SUBGRAPH_ID>
        return f"https://gateway.thegraph.com/api/{gateway_api_key}/subgraphs/id/{subgraph_id}"

    raise RuntimeError(
        "GraphQL endpoint not configured. Set one of: GRAPHQL_ENDPOINT, "
        "GRAPH_GATEWAY_API_KEY (preferred), or GRAPH_STUDIO_PROJECT_ID/GRAPH_STUDIO_SUBGRAPH_NAME/GRAPH_STUDIO_VERSION."
    )
    
def strip_nulls(obj, *, drop_empty_containers=True, drop_empty_strings=False):
    """
    Recursively remove:
      - dict keys whose value is None
      - list/tuple items that become None after stripping
      - optionally empty dicts/lists/tuples (drop_empty_containers=True)
      - optionally empty strings (drop_empty_strings=True)

    Notes:
      - Never removes False, 0, or "" (unless drop_empty_strings=True).
      - Returns None if the *entire* object becomes empty and drop_empty_containers=True.
    """
    # None -> drop
    if obj is None:
        return None

    # Strings
    if isinstance(obj, str):
        if drop_empty_strings and obj == "":
            return None
        return obj

    # Dict
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            pruned = strip_nulls(v, drop_empty_containers=drop_empty_containers,
                                   drop_empty_strings=drop_empty_strings)
            if pruned is None:
                continue
            # If container and empty + dropping empties -> skip
            if drop_empty_containers and isinstance(pruned, (dict, list, tuple)) and len(pruned) == 0:
                continue
            out[k] = pruned
        if drop_empty_containers and len(out) == 0:
            return None
        return out

    # List/Tuple
    if isinstance(obj, (list, tuple)):
        out_list = []
        for item in obj:
            pruned = strip_nulls(item, drop_empty_containers=drop_empty_containers,
                                  drop_empty_strings=drop_empty_strings)
            if pruned is None:
                continue
            if drop_empty_containers and isinstance(pruned, (dict, list, tuple)) and len(pruned) == 0:
                continue
            out_list.append(pruned)
        if isinstance(obj, tuple):
            out = tuple(out_list)
        else:
            out = out_list
        if drop_empty_containers and len(out) == 0:
            return None
        return out

    # Numbers, bools, anything else -> keep
    return obj


def _introspect_schema(url: str, headers: Optional[Dict[str,str]]=None) -> Dict[str, Any]:
    """Get GraphQL schema via introspection query."""
    query = """
        query I_Nano {
            Q: __type(name: "Query") {
                f: fields {
                n: name
                a: args { n: name, t: type { ...TR } }
                t: type { ...TR }
                }
            }
        }

        fragment TR on __Type {
            k: kind
            n: name
            o: ofType { k: kind, n: name, o: ofType { k: kind, n: name } }
        }

    """
    result = _graphql_post(url, query, headers=headers)
    logging.info(f"Schema introspection result: {json.dumps(result, indent=2)}")
    return result
  
def _build_query_from_schema(schema_data: Dict[str, Any], hint: str, subgraph_id: str) -> str:
    """Build GraphQL query using LangChain to analyze schema and construct appropriate fields."""
    if not USE_LLM:
        raise RuntimeError("LangChain/OpenAI required for schema-based query building")

    from langchain_openai import ChatOpenAI
    from langchain_core.prompts import ChatPromptTemplate

    llm = ChatOpenAI(model=os.getenv("OPENAI_MODEL", "gpt-5-mini"), temperature=0.15)
    SYSTEM_PROMPT = """
        You are a GraphQL query generator. Be exact, literal, and deterministic.

        INPUT
        - A GraphQL introspection result (or SDL) for a single schema.

        GOAL
        - Return ONE GraphQL operation that lists all **pool-like** entities with a normalized, minimal selection.
        - The operation must compile against the provided schema (use only names/args that actually exist).

        TARGET (normalized via aliases)
        - pools_all: pool_key (id), pool_address (if present), pool_type (if present), fee_bps (effective per-pool fee if present), token_count, created_at
        - pool_tokens_all: pool_key, position_index, token_address, weight (if present)

        POOL DETECTION (schema-driven)
        1) Inspect the **Query** type from the provided schema. From its fields, choose exactly **one** list field whose element type is OBJECT/INTERFACE and appears pool-like. Do **not** invent names.
        2) A field is pool-like if its element type:
        - has an identity (e.g., an ``id`` field), and
        - has any token relationship: an array like ``tokens``/``inputTokens``/``outputTokens``/``underlyingTokens``, or pair-style fields like ``token0`` and ``token1``.
        3) If multiple candidates match, select the one whose element type exposes the richest token information (arrays preferred over pair-style). If none match, select the list field whose element type has ``id`` and any token-like relation; if still none, pick the closest match in the schema, but never invent a name.

        FIELD MAPPING (only if present in the schema)
        - pool_key: map to the element type’s ``id``.
        - pool_address: prefer ``address`` or ``poolAddress``; if uncertain, omit.
        - pool_type: use a field literally named ``type`` or any single-field discriminator that exists; otherwise omit.
        - fee_bps: map **directly** from an existing field (no math). Candidates include: ``fee``, ``feeBps``, ``feeTier``, ``swapFee``, ``protocolFee``, or nested ``fees {{ feePercentage }}`` / ``fees {{ bps }}``. If multiple exist, choose the per-POOL effective swap fee. If none exist, omit.
        - token_count: use ``tokenCount`` if it exists; otherwise omit.
        - created_at: prefer any timestamp-like field if it exists (e.g., ``createdAtTimestamp``, ``createdAtBlockNumber``, ``timestamp``, ``createdAt``, ``created``).

        TOKEN SELECTION (deterministic, from schema)
        - If the element type has a **token array** (e.g., ``tokens`` or ``inputTokens``), select it as:
        - ``pool_tokens_all: <arrayName> {{ token_address: id }}`` and include ``weight`` only if it exists on that token type.
        - Else if it exposes **pair-style** fields (``token0``/``token1``), select both in that order and expose ``token_address: id`` for each.
        - Only include ``position_index`` if the schema provides an explicit positional/index field. Do **not** fabricate constants.

        QUERY REQUIREMENTS (only use args that exist on the chosen root field)
        - Must be a single operation with a **single top-level list** root (the chosen Query field).
        - Prefer pagination with ``first`` and ``skip`` **only if** they exist on that root field.
        - Prefer sorting with ``orderBy``/``orderDirection`` **only if** those args exist on that root field.
        - If ``orderBy`` exists, choose a valid enum value that sorts by a unique identifier (e.g., ``id``). If no id-like key exists, choose any valid value from the enum. If ``orderBy`` is not supported, omit both sorting args.
        - Use **aliases** to normalize to the TARGET names.
        - Prefer minimal payloads. Never include fields or args that are not present in the schema.

        OUTPUT
        - Return **only** the final GraphQL query string. No prose, comments, or variables JSON.

        SELF-CHECK (fix silently before returning)
        - The chosen root field name is **exactly** a field on the schema’s Query type and returns a LIST.
        - Every argument you use (``first``, ``skip``, ``orderBy``, ``orderDirection``) exists on that root field.
        - Every selected field exists on its parent type, with correct list/nullable shape.
        - If any mapped field (address/type/fee/token_count/created_at) or token accessor is missing, omit it or switch to the next available candidate from the schema.
    """


    prompt = ChatPromptTemplate.from_messages([
        ("system", SYSTEM_PROMPT),
        ("human", "Schema:\n{schema}")
    ])
    
    chain = prompt | llm
    
    prompt_vars = {
        "schema": json.dumps(schema_data),
    }
    logging.info(f"Prompt variables: {prompt_vars}")
    
    response = chain.invoke(prompt_vars)
    logging.info(f"LLM response: {response.content}")

    # Extract GraphQL query from response
    # The LLM should return only the GraphQL query string
    query_content = response.content.strip()
    logging.info(f"Raw LLM response content: {repr(query_content)}")

    # Check if response looks like JSON (if so, there's a problem)
    if query_content.startswith('{') and query_content.endswith('}'):
        logging.error(f"LLM returned JSON instead of GraphQL query: {query_content}")
        raise RuntimeError(f"LLM returned JSON instead of GraphQL query: {query_content}")

    # Remove any markdown code blocks if present
    if query_content.startswith('```'):
        lines = query_content.split('\n')
        if lines[0].startswith('```'):
            lines = lines[1:]  # Remove opening ```
        if lines and lines[-1].startswith('```'):
            lines = lines[:-1]  # Remove closing ```
        query_content = '\n'.join(lines).strip()

    # Basic validation - should contain 'query' keyword
    if 'query' not in query_content.lower():
        logging.error(f"LLM response doesn't appear to be a GraphQL query: {repr(query_content)}")
        raise RuntimeError(f"LLM response doesn't appear to be a GraphQL query: {query_content}")

    logging.info(f"Extracted GraphQL query: {query_content}")
    return query_content

def _improve_query_with_ai(schema_data: Dict[str, Any], original_query: str, error_message: str, subgraph_id: str, attempt: int) -> str:
    """Use AI to improve a GraphQL query based on error feedback."""
    if not USE_LLM:
        raise RuntimeError("LangChain/OpenAI required for query improvement")

    from langchain_openai import ChatOpenAI
    from langchain_core.prompts import ChatPromptTemplate

    llm = ChatOpenAI(model=os.getenv("OPENAI_MODEL", "gpt-4-mini"), temperature=0.15)

    IMPROVE_QUERY_PROMPT = """
    You are a GraphQL query improvement specialist for The Graph protocol subgraphs.

    INPUT:
    - Original GraphQL query that failed
    - Error message from the GraphQL API
    - Schema introspection data
    - Attempt number (for context)

    TASK:
    Fix the GraphQL query to resolve the error. Common issues and solutions:

    1. Field does not exist: Remove or replace the problematic field
    2. Argument not supported: Remove invalid arguments or use correct ones
    3. Type mismatch: Fix field selections based on schema
    4. Missing required fields: Add any required fields
    5. Pagination issues: Fix first/skip/orderBy arguments
    6. Nested field access: Ensure proper field traversal

    REQUIREMENTS:
    - Return ONLY the corrected GraphQL query string
    - Maintain the same query structure and aliases (pools_all, pool_tokens_all, etc.)
    - Keep pagination parameters ($first, $skip, orderBy, orderDirection)
    - Ensure all selected fields exist in the schema
    - If a field doesn't exist, remove it rather than guessing
    - Be more conservative with attempt {attempt} - remove problematic fields if unsure

    SCHEMA ANALYSIS:
    - Check that every selected field exists on its type
    - Verify arguments are valid for each field
    - Ensure proper field types (scalar vs object vs list)

    OUTPUT:
    Return only the corrected GraphQL query string. No explanations, comments, or markdown formatting.
    """

    prompt = ChatPromptTemplate.from_messages([
        ("system", IMPROVE_QUERY_PROMPT.format(attempt=attempt)),
        ("human", "Original Query:\n{original_query}\n\nError:\n{error}\n\nSchema:\n{schema}")
    ])

    chain = prompt | llm

    prompt_vars = {
        "original_query": original_query,
        "error": error_message,
        "schema": json.dumps(schema_data, indent=2),
    }

    logging.info(f"Improving query for attempt {attempt}")
    logging.info(f"Original query: {original_query}")
    logging.info(f"Error: {error_message}")

    response = chain.invoke(prompt_vars)
    improved_query = response.content.strip()

    # Clean up response (remove markdown if present)
    if improved_query.startswith('```'):
        lines = improved_query.split('\n')
        if lines[0].startswith('```'):
            lines = lines[1:]
        if lines and lines[-1].startswith('```'):
            lines = lines[:-1]
        improved_query = '\n'.join(lines).strip()

    logging.info(f"Improved query: {improved_query}")
    return improved_query

def _fetch_pools_from_graph(query: str, subgraph_id: str) -> str:
    endpoint = _determine_graphql_endpoint(subgraph_id)
    headers = {"Content-Type": "application/json"}

    logging.info(f"Sending GraphQL query to {endpoint}")
    logging.info(f"Query: {repr(query)}")

    response = requests.post(endpoint, headers=headers, json={"query": query}, timeout=60)
    response.raise_for_status()

    logging.info(f"Response status: {response.status_code}")
    logging.info(f"Response content: {repr(response.text)}")

    # Return the raw response content as requested
    return response.text

MINIO_BUCKET = os.getenv("MINIO_BUCKET", "thegraph")
GRAPH_API_KEY = os.getenv("GRAPH_GATEWAY_API_KEY")
DEFAULT_HEADERS = {"Authorization": f"Bearer {GRAPH_API_KEY}"} if GRAPH_API_KEY else None


def _upload_to_minio(data, protocol_name: str) -> str:
    """Upload data to MinIO under pools/{protocol_name}/timestamp path."""
    endpoint = os.getenv("MINIO_ENDPOINT", "minio:9000")
    access_key = os.getenv("MINIO_ACCESS_KEY") or os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_SECRET_KEY") or os.getenv("MINIO_ROOT_PASSWORD")

    if not access_key or not secret_key:
        raise RuntimeError("MinIO credentials are not set. Provide MINIO_ACCESS_KEY/SECRET or MINIO_ROOT_USER/PASSWORD.")

    client = Minio(
        endpoint,
        access_key=access_key,
        secret_key=secret_key,
        secure=False if endpoint.startswith("minio:") or ":9000" in endpoint else True,
    )

    try:
        if not client.bucket_exists(MINIO_BUCKET):
            client.make_bucket(MINIO_BUCKET)
    except S3Error as err:
        if err.code != "BucketAlreadyOwnedByYou":
            raise

    now = datetime.now(timezone.utc)
    timestamp = now.strftime("%Y%m%dT%H%M%SZ")
    object_name = f"pools/{protocol_name}/{timestamp}.json"

    # Handle both raw response text and structured data
    if isinstance(data, str):
        # Raw response text (already JSON)
        data_bytes = data.encode("utf-8")
    else:
        # Structured data (serialize to JSON)
        data_bytes = json.dumps(data, separators=(",", ":")).encode("utf-8")

    client.put_object(
        bucket_name=MINIO_BUCKET,
        object_name=object_name,
        data=BytesIO(data_bytes),
        length=len(data_bytes),
        content_type="application/json",
    )

    return f"s3://{MINIO_BUCKET}/{object_name}"

MINIO_DATASET = Dataset(f"s3://{MINIO_BUCKET}/pools")

with DAG(
    dag_id="subgraphs_to_minio",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["thegraph", "minio", "ethereum", "pools"],
) as dag:
    
    start = EmptyOperator(task_id="start")

    @task
    def load_registry() -> List[Dict[str,Any]]:
        """Load active Ethereum subgraphs from registry table."""
        sql = """
            SELECT provider_code, provider_name, chain_id, subgraph_id,
                   COALESCE(pools_entity_hint,'pools') AS hint
            FROM ops_subgraphs
            WHERE chain_id = 1 AND is_active = true
            ORDER BY provider_code
        """
        results = _pg_query(sql)
        logging.info(f"Found {len(results)} active Ethereum subgraphs")
        return results

    @task
    def fetch_provider(entry: Dict[str,Any]) -> Dict[str, Any]:
        """Fetch pool data from a single subgraph provider with self-healing retry logic."""
        provider = entry["provider_code"]
        subgraph_id = entry["subgraph_id"]
        """ Example URL: https://gateway.thegraph.com/api/[api-key]/subgraphs/id/C4ayEZP2yTXRAB8vSaTrgN4m9anTe9Mdm2ViyiAuV9TV"""
        url = f"https://gateway.thegraph.com/api/{os.getenv('GRAPH_GATEWAY_API_KEY')}/subgraphs/id/{subgraph_id}"
        logging.info(f"[{provider}] Starting fetch from https://gateway.thegraph.com/api/API_KEY_HERE/subgraphs/id/{subgraph_id}")

        # 1. Get schema (only once, as it should be stable)
        try:
            schema = _introspect_schema(url, headers=DEFAULT_HEADERS)
            logging.info(f"[{provider}] Schema introspection successful")
        except Exception as e:
            logging.error(f"[{provider}] Schema introspection failed: {e}")
            raise

        # Strip nulls from schema to clean up any null values
        schema = strip_nulls(schema)
        logging.info(f"[{provider}] Schema cleaned of null values")

        # 2. Build initial query
        try:
            current_query = _build_query_from_schema(schema, entry["hint"], subgraph_id)
            logging.info(f"[{provider}] Initial query built successfully")
            logging.info(f"[{provider}] Initial query: {current_query}")
        except Exception as e:
            logging.error(f"[{provider}] Initial query building failed: {e}")
            raise

        # 3. Fetch pools with self-healing retry logic
        max_attempts = 3
        last_error = None

        for attempt in range(1, max_attempts + 1):
            try:
                logging.info(f"[{provider}] Attempt {attempt}/{max_attempts} - Fetching pools")
                response_text = _fetch_pools_from_graph(current_query, subgraph_id)
                logging.info(f"[{provider}] Response fetched successfully on attempt {attempt}")
                logging.info(f"[{provider}] Response size: {len(response_text)} characters")

                # Return response data and provider information for storage
                return {
                    "response": response_text,
                    "provider_code": provider,
                    "subgraph_id": subgraph_id,
                    "provider_name": entry.get("provider_name", provider),
                    "fetched_at": datetime.now(timezone.utc).isoformat()
                }

            except Exception as e:
                last_error = e
                error_msg = str(e)
                logging.warning(f"[{provider}] Attempt {attempt}/{max_attempts} failed: {error_msg}")

                # If this is not the last attempt and we have LLM available, try to improve the query
                if attempt < max_attempts and USE_LLM:
                    try:
                        logging.info(f"[{provider}] Attempting to improve query using AI for attempt {attempt + 1}")
                        current_query = _improve_query_with_ai(
                            schema_data=schema,
                            original_query=current_query,
                            error_message=error_msg,
                            subgraph_id=subgraph_id,
                            attempt=attempt + 1
                        )
                        logging.info(f"[{provider}] Query improved for next attempt")
                        # Add a small delay between attempts
                        time.sleep(2)
                    except Exception as improve_error:
                        logging.error(f"[{provider}] Failed to improve query: {improve_error}")
                        # Continue with the same query if improvement fails
                        time.sleep(2)
                elif attempt < max_attempts:
                    logging.info(f"[{provider}] No LLM available, retrying with same query after delay")
                    time.sleep(2)

        # If we get here, all attempts failed
        logging.error(f"[{provider}] All {max_attempts} attempts failed. Last error: {last_error}")
        raise RuntimeError(f"[{provider}] Failed to fetch pools after {max_attempts} attempts. Last error: {last_error}")
          
    @task(outlets=[MINIO_DATASET])
    def store_to_minio(fetched_data: Dict[str, Any]) -> str:
        """Store fetched response data to MinIO under pools/{protocol_name}/timestamp."""
        response_text = fetched_data["response"]
        protocol_name = fetched_data["provider_code"]

        logging.info(f"[{protocol_name}] Storing response ({len(response_text)} chars) to MinIO")

        # Upload to MinIO
        minio_uri = _upload_to_minio(response_text, protocol_name)

        logging.info(f"[{protocol_name}] Successfully stored data at: {minio_uri}")
        return minio_uri

    registry = load_registry()
    fetched = fetch_provider.expand(entry=registry)
    stored = store_to_minio.expand(fetched_data=fetched)

    start >> registry >> fetched >> stored