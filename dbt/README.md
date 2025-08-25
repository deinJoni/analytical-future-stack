# DBT Project for Airflow Data Warehouse

This DBT project manages the data warehouse tables for the Airflow project.

## Models

### pools.sql
Base table for Uniswap pools loaded from MinIO. Currently a placeholder table structure.

### ops_subgraphs.sql
Registry table for subgraph providers and their configuration. This table:

- **Creates the table structure** with proper constraints and indexes
- **Populates with sample data** for common AMM providers
- **Handles table creation** through DBT materialization (no separate migrations needed)

#### Table Structure:
- `provider_code` (TEXT, PRIMARY KEY): Short identifier for the provider (e.g., 'uni-v2', 'curve')
- `provider_name` (TEXT, NOT NULL): Friendly name for the provider
- `chain_id` (INT, NOT NULL, DEFAULT 1): EVM chain ID (1 = Ethereum mainnet)
- `subgraph_url` (TEXT, NOT NULL): Full HTTPS URL of the GraphQL endpoint
- `pools_entity_hint` (TEXT): Optional top-level entity name for pools (e.g., 'pools', 'pairs')
- `is_active` (BOOLEAN, NOT NULL, DEFAULT TRUE): Whether this provider should be processed by DAGs
- `created_at` (TIMESTAMPTZ, NOT NULL, DEFAULT now()): Record creation timestamp
- `updated_at` (TIMESTAMPTZ, NOT NULL, DEFAULT now()): Record update timestamp

#### Included Providers:
- **Uniswap v2** (`uni-v2`) - Uses 'pairs' entity
- **Uniswap v3** (`uni-v3`) - Uses 'pools' entity
- **Curve Finance** (`curve`) - Uses 'pools' entity
- **Balancer v2** (`balancer-v2`) - Uses 'pools' entity

## Data Warehouse Schema

This DBT project implements a comprehensive data warehouse schema with two layers:

### 🥈 Silver Layer (Raw Data)

#### silver.tokens
Raw token data ingested from various DeFi protocols.

**Table Structure:**
- `network_id` (INT, NOT NULL): Chain reference ID
- `address` (TEXT, NOT NULL): Token contract address
- `symbol` (TEXT, NOT NULL): Token ticker symbol
- `decimals` (INT, NOT NULL): Token decimal places
- `src_protocol` (TEXT, NOT NULL): Protocol name (uniswap, curve, balancer, etc.)
- `src_version` (TEXT, NOT NULL): Protocol version (v2, v3, v4, etc.)
- `ingested_at` (TIMESTAMP, NOT NULL): Timestamp when data was ingested

**Primary Key:** `(network_id, address)`

#### silver.pools_all
Raw pool data ingested from various DeFi protocols.

**Table Structure:**
- `network_id` (INT, NOT NULL): Chain reference ID
- `src_protocol` (TEXT, NOT NULL): Protocol name
- `src_version` (TEXT, NOT NULL): Protocol version
- `subgraph_id` (TEXT, NOT NULL): Subgraph identifier used for ingestion
- `pool_key` (TEXT, NOT NULL): Unique identifier from source (address or UID)
- `pool_address` (TEXT, NOT NULL): Pool contract address
- `pool_type` (TEXT, NOT NULL): Pool type (constant_product, stableswap, etc.)
- `fee_bps` (INT, NOT NULL): Swap fee in basis points
- `token_count` (INT, NOT NULL): Number of tokens in pool
- `created_at` (TIMESTAMP, NOT NULL): Pool creation timestamp

**Primary Key:** `(network_id, pool_key)`

#### silver.pool_tokens_all
Raw pool token composition data.

**Table Structure:**
- `network_id` (INT, NOT NULL): Chain reference ID
- `src_protocol` (TEXT, NOT NULL): Protocol name
- `src_version` (TEXT, NOT NULL): Protocol version
- `pool_key` (TEXT, NOT NULL): Matches silver.pools_all.pool_key
- `position_index` (INT, NOT NULL): Token order (0..N)
- `token_address` (TEXT, NOT NULL): Token contract address
- `weight` (NUMERIC): Normalized weight if applicable

**Primary Key:** `(network_id, pool_key, position_index)`

### 🏆 Gold Layer (Dimensions & Facts)

#### Dimension Tables

##### gold.dim_protocol
Protocol dimension table for protocol reference data.

**Table Structure:**
- `protocol_id` (SERIAL, PRIMARY KEY): Auto-generated protocol ID
- `name` (TEXT, NOT NULL): Protocol name
- `major_version` (TEXT, NOT NULL): Major version (v2, v3, v4, etc.)
- `subgraph_id` (TEXT): Identifier of source subgraph

**Unique Constraint:** `(name, major_version)`

##### gold.dim_network
Network/chain dimension table.

**Table Structure:**
- `network_id` (SERIAL, PRIMARY KEY): Auto-generated network ID
- `chain_id` (INT, NOT NULL, UNIQUE): EVM chain ID
- `name` (TEXT, NOT NULL): Chain name

**Unique Constraint:** `chain_id`

##### gold.dim_token
Token dimension table.

**Table Structure:**
- `token_id` (SERIAL, PRIMARY KEY): Auto-generated token ID
- `network_id` (INT, NOT NULL): Foreign key to dim_network
- `address` (TEXT, NOT NULL): Token contract address
- `symbol` (TEXT, NOT NULL): Token symbol
- `decimals` (INT, NOT NULL): Token decimals

**Unique Constraint:** `(network_id, address)`

#### Fact Tables

##### gold.pool_core
Core pool information fact table.

**Table Structure:**
- `pool_id` (SERIAL, PRIMARY KEY): Auto-generated pool ID
- `protocol_id` (INT, NOT NULL): Foreign key to dim_protocol
- `network_id` (INT, NOT NULL): Foreign key to dim_network
- `pool_address` (TEXT, NOT NULL): Pool contract address
- `pool_type` (TEXT, NOT NULL): Pool type
- `fee_bps` (INT, NOT NULL): Fee in basis points
- `token_count` (INT, NOT NULL): Number of tokens in pool
- `created_at` (TIMESTAMP, NOT NULL): Pool creation timestamp

**Unique Constraint:** `(protocol_id, network_id, pool_address)`

##### gold.pool_tokens
Pool token composition fact table.

**Table Structure:**
- `pool_id` (INT, NOT NULL): Foreign key to pool_core
- `token_id` (INT, NOT NULL): Foreign key to dim_token
- `position_index` (INT, NOT NULL): Token position in pool
- `weight` (NUMERIC): Token weight in pool

**Primary Key:** `(pool_id, token_id, position_index)`

## Data Relationships

```
silver.tokens → gold.dim_token (address + network_id)
silver.pools_all → gold.pool_core (pool_key/pool_address)
silver.pool_tokens_all → gold.pool_tokens (pool_key → pool_core, token_address → dim_token)

gold.pool_core → gold.dim_protocol (protocol_id)
gold.pool_core → gold.dim_network (network_id)
gold.pool_tokens → gold.pool_core (pool_id)
gold.pool_tokens → gold.dim_token (token_id)
```

## Running DBT

### Via Docker Compose:
The DBT service runs automatically during startup and creates both tables:
```bash
docker-compose up dbt
```

### Manual DBT Commands:
```bash
# Run all models
dbt run

# Run specific models
dbt run --select pools ops_subgraphs

# Run Silver layer models only
dbt run --select silver.*

# Run Gold layer models only
dbt run --select gold.*

# Run specific dimension tables
dbt run --select gold.dim_*

# Test models
dbt test

# Generate documentation
dbt docs generate
dbt docs serve
```

## Adding New Providers

To add a new provider, edit `dbt/models/ops_subgraphs.sql` and add a new `union all` block:

```sql
union all

select
    'new-provider' as provider_code,
    'New Provider Name' as provider_name,
    1 as chain_id,
    'https://api.thegraph.com/subgraphs/name/...' as subgraph_url,
    'pools' as pools_entity_hint,
    true as is_active,
    now() as created_at,
    now() as updated_at
```

Then run:
```bash
dbt run --select ops_subgraphs
```

## Disabling Providers

To disable a provider, change `true as is_active` to `false as is_active` in the model and re-run DBT.

## Airflow Integration

The Airflow DAG `graph_uniswap_v2_to_minio.py` queries this table to:
1. Get all active providers (`is_active = true`)
2. Use the `pools_entity_hint` for better GraphQL query generation
3. Support multiple AMM providers through the registry

## Schema and Tests

The `schema.yml` file defines:
- Column descriptions and data types
- Data quality tests (not_null, unique)
- Model documentation

Run tests with:
```bash
# Test all models
dbt test

# Test specific models
dbt test --select ops_subgraphs

# Test Silver layer models
dbt test --select silver.*

# Test Gold layer models
dbt test --select gold.*
```
