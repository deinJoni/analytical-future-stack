from __future__ import annotations
import os, json, time, requests
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import logging
from io import BytesIO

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

def _introspect_schema(url: str, headers: Optional[Dict[str,str]]=None) -> Dict[str, Any]:
    """Get GraphQL schema via introspection query."""
    query = """
    query IntrospectionQuery {
      __schema {
        types { 
          name 
          kind 
          fields { 
            name 
            type { 
              kind 
              name 
              ofType { 
                kind 
                name 
                ofType { 
                  kind 
                  name 
                } 
              } 
            } 
          } 
        }
        queryType { name }
      }
    }"""
    result = _graphql_post(url, query, headers=headers)
    logging.info(f"Schema introspection result: {json.dumps(result, indent=2)}")
    return result
  
def _build_query_from_schema(schema_data: Dict[str, Any], hint: str) -> Dict[str, str]:
    """Build GraphQL query using LangChain to analyze schema and construct appropriate fields."""
    if not USE_LLM:
        raise RuntimeError("LangChain/OpenAI required for schema-based query building")
    
    from langchain_openai import ChatOpenAI
    from langchain_core.prompts import ChatPromptTemplate
    import re
    
    llm = ChatOpenAI(model=os.getenv("OPENAI_MODEL", "gpt-5"), temperature=0.25)
  
    
    prompt = ChatPromptTemplate.from_messages([
        ("system", """
         You are a GraphQL query generator for DeFi subgraphs.
INPUTS:

GraphQL introspection/SDL of a subgraph (paste below).

Target Silver fields we must extract:

pools_all: pool_key (id), pool_address (if present), pool_type (if present), fee_bps (single effective fee if present), token_count, created_at

pool_tokens_all: pool_key, position_index, token_address, weight (if present)

tokens: address (id), symbol, decimals
TASK:

From the schema, detect the correct root collection for pools (e.g., pairs, pools, liquidityPools) and tokens (e.g., tokens, coins).

Generate one paginated GraphQL query (using first, skip, orderBy: id, orderDirection: asc) that returns exactly the fields above, using GraphQL aliases to normalize names to the target field list.

Include nested token objects/arrays for pool composition and any available fee field (fee, feeTier, swapFee, fees.feePercentage); if multiple, choose the per-pool effective swap fee.

If pool has N tokens, return them in deterministic order (source order or by address) and expose an index as position_index via aliases.

Prefer minimal payload (no extraneous fields).

The query must compile against the provided schema (use actual field/type names from the schema).
OUTPUT:

Return only the final GraphQL query string (no commentary, no variables JSON).
Example response format:
{{"root_field": "pools", "fields_fragment": "{{ id tokens {{ id symbol address }} swapFee }}"}}"""),
        
        ("human", """Schema: {schema}""")
    ])
    
    chain = prompt | llm
    
    prompt_vars = {
        "schema": json.dumps(schema_data),
    }
    logging.info(f"Prompt variables: {prompt_vars}")
    
    response = chain.invoke(prompt_vars)
    logging.info(f"LLM response: {response.content}")
    
    # Parse JSON from response
    json_match = re.search(r'\{.*\}', response.content, re.DOTALL)
    if json_match:
        try:
                json_str = json_match.group(0)
                parsed = json.loads(json_str)
                if 'root_field' in parsed and 'fields_fragment' in parsed:
                    logging.info(f"Parsed query spec: {parsed}")
                return parsed
        except json.JSONDecodeError as e:
            logging.error(f"JSON parsing failed: {e}")
    
    raise RuntimeError(f"Failed to parse LLM response: {response.content}")

MINIO_BUCKET = os.getenv("MINIO_BUCKET", "thegraph")
GRAPH_API_KEY = os.getenv("GRAPH_GATEWAY_API_KEY")
DEFAULT_HEADERS = {"Authorization": f"Bearer {GRAPH_API_KEY}"} if GRAPH_API_KEY else None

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
    def fetch_provider(entry: Dict[str,Any]) -> Dict[str,Any]:
        """Fetch pool data from a single subgraph provider."""
        provider = entry["provider_code"]
        subgraph_id = entry["subgraph_id"]
        """ Example URL: https://gateway.thegraph.com/api/[api-key]/subgraphs/id/C4ayEZP2yTXRAB8vSaTrgN4m9anTe9Mdm2ViyiAuV9TV"""
        url = f"https://gateway.thegraph.com/api/{os.getenv('GRAPH_GATEWAY_API_KEY')}/subgraphs/id/{subgraph_id}"
        logging.info(f"[{provider}] Starting fetch from https://gateway.thegraph.com/api/API_KEY_HERE/subgraphs/id/{subgraph_id}")

        # 1. Get schema
        try:
            schema = _introspect_schema(url, headers=DEFAULT_HEADERS)
            logging.info(f"[{provider}] Schema introspection successful")
        except Exception as e:
            logging.error(f"[{provider}] Schema introspection failed: {e}")
            raise
        
        # 2. Build query
        try:
            query = _build_query_from_schema(schema, entry["hint"])
            logging.info(f"[{provider}] Query built successfully")
            logging.info(f"[{provider}] Query: {query}")
        except Exception as e:
            logging.error(f"[{provider}] Query building failed: {e}")
            raise
          
    registry = load_registry()
    fetched = fetch_provider.expand(entry=registry)

    start >> registry >> fetched