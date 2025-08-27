# DeFi Data Pipeline Platform

A comprehensive, production-ready data pipeline platform for collecting, processing, and visualizing DeFi (Decentralized Finance) protocol data using modern data engineering practices.

## 🏗️ Architecture Overview

This platform implements a sophisticated ETL (Extract, Transform, Load) pipeline that ingests blockchain data from multiple DeFi protocols, processes it through a modern data stack, and provides interactive visualizations.

### Core Components

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   TheGraph API  │───▶│     MinIO       │───▶│  PostgreSQL     │───▶│   Streamlit     │
│   (Blockchain   │    │   (Object      │    │   (Data         │    │   (Dashboard    │
│    Data)        │    │    Storage)     │    │   Warehouse)     │    │   & Analytics)  │
└─────────────────┘    └─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │                       │
         └───────────────────────┼───────────────────────┼───────────────────────┘
                                 │                       │
                    ┌─────────────────┐    ┌─────────────────┐
                    │     Airflow     │    │      DBT        │
                    │   (Orchestration)│    │  (Transform)    │
                    │   + AI Query    │    │  (Data Models)  │
                    │   Generation    │    │                  │
                    └─────────────────┘    └─────────────────┘
```

### Data Warehouse Architecture

The DBT layer implements a modern data warehouse with two distinct layers:

**🥈 Silver Layer (Raw Staging):**
- `silver.tokens` - Raw token data from protocols
- `silver.pools_all` - Raw pool data from protocols
- `silver.pool_tokens_all` - Raw pool token composition

**🏆 Gold Layer (Analytics-Ready):**
- **Dimensions**: `dim_protocol`, `dim_network`, `dim_token`
- **Facts**: `pool_core`, `pool_tokens`
- Normalized schema with proper relationships and constraints

### Technology Stack

- **Orchestration**: Apache Airflow 3.0.4 with CeleryExecutor
- **Data Storage**: MinIO (S3-compatible object storage)
- **Data Warehouse**: PostgreSQL with pgvector extension
- **Data Transformation**: DBT (Data Build Tool) with Silver & Gold layer architecture
- **Visualization**: Streamlit
- **AI/ML**: LangChain + OpenAI GPT models
- **Message Queue**: Redis
- **Containerization**: Docker Compose

## 🚀 Quick Start

### Prerequisites

- Docker and Docker Compose
- At least 4GB RAM and 2 CPU cores
- TheGraph API key (for blockchain data access)
- OpenAI API key (for AI-powered query generation)

### Environment Setup

1. **Clone the repository**
   ```bash
   git clone <repository-url>
   cd airflow-docker
   ```

2. **Create environment file**
   ```bash
   cp .env.example .env
   ```

   Then edit `.env` and replace the placeholder values with your actual credentials:

3. **Configure required environment variables**
   ```bash
   # TheGraph API Configuration
   GRAPH_GATEWAY_API_KEY=your_thegraph_api_key_here

   # OpenAI Configuration
   OPENAI_API_KEY=your_openai_api_key_here
   OPENAI_MODEL=gpt-4  # or gpt-3.5-turbo

   # Database Configuration
   POSTGRES_DB_WAREHOUSE=defi_datawarehouse
   POSTGRES_USER_WAREHOUSE=defi_user
   POSTGRES_PASSWORD_WAREHOUSE=secure_password_here

   # Optional: MinIO Configuration
   MINIO_ROOT_USER=minio
   MINIO_ROOT_PASSWORD=minio12345
   ```

4. **Launch the platform**
   ```bash
   # Start all services
   docker-compose up -d

   # View logs
   docker-compose logs -f

   # Stop services
   docker-compose down
   ```

### Access Points

- **Airflow UI**: http://localhost:8080 (admin/airflow)
- **MinIO Console**: http://localhost:9001 (minio/minio12345)
- **Streamlit Dashboard**: http://localhost:8501
- **Flower (Celery Monitor)**: http://localhost:5555

## 🤖 Self-Healing DAG Feature

The `subgraphs_to_minio.py` DAG includes an advanced AI-powered self-healing mechanism for robust data collection:

### How Self-Healing Works:
1. **Initial Query Generation**: Uses AI (LangChain + OpenAI) to generate optimized GraphQL queries based on subgraph schema introspection
2. **Intelligent Retry Logic**:
   - If a GraphQL query fails, the system captures the error message
   - Feeds the error + original query + schema to AI for analysis
   - Generates an improved query addressing the specific error
   - Retries up to 3 times with progressively better queries
3. **Error-Aware Improvements**: Each retry learns from the previous failure to generate more compatible queries

### Self-Healing Benefits:
- **Automatic Error Recovery**: No manual intervention needed for common GraphQL issues
- **Schema Compatibility**: Handles varying subgraph schemas across different protocols
- **Robust Data Collection**: Increases success rate when fetching from diverse subgraphs
- **Cost Efficiency**: Reduces failed DAG runs and manual debugging time
- **Detailed Logging**: Tracks all attempts and query improvements for analysis

### Self-Healing Configuration:
- Requires `OPENAI_API_KEY` environment variable for AI-powered improvements
- Retries up to 3 times maximum with 2-second delays between attempts
- Falls back to simple retry (without AI improvement) if LLM is unavailable
- Maintains query structure while fixing specific field/argument issues

### Example Self-Healing Flow:
```
Attempt 1: Query fails with "Field 'feeTier' does not exist"
Attempt 2: AI removes feeTier field, adds delay, retries successfully
         or
Attempt 2: Still fails with different error, AI makes further adjustments
Attempt 3: Final attempt with maximally compatible query
```

## 📊 Data Pipeline

### 1. Data Ingestion (`subgraphs_to_minio`)

**Purpose**: Collects liquidity pool data from multiple DeFi protocols using TheGraph API.

**Key Features**:
- **Multi-Protocol Support**: Uniswap v2/v3, Curve Finance, Balancer v2
- **AI-Powered Query Building**: Uses LangChain + OpenAI to dynamically generate GraphQL queries
- **Schema-Aware**: Introspects GraphQL schemas to build appropriate queries
- **Date-Partitioned Storage**: Organizes data by date for efficient querying
- **Provider Registry**: Reads from `ops_subgraphs` table to discover active providers

**Output**: Raw JSON data stored in MinIO with paths like:
```
s3://thegraph/raw/ethereum/uniswap-v3/pools/date=2025-01-15/part-1640995200.json
```

### 2. Data Loading (`load_pools_from_minio_to_postgres`)

**Purpose**: Loads processed pool data into the analytical data warehouse.

**Key Features**:
- **Dataset-Driven**: Automatically triggered when new data arrives in MinIO
- **Incremental Loading**: Uses upsert logic to handle duplicates
- **Data Transformation**: Extracts token symbols, addresses, fee tiers, timestamps
- **Conflict Resolution**: Updates existing records based on pool_id

**Transformation Logic**:
```sql
INSERT INTO public.pools (
    pool_id, token0_symbol, token0_address,
    token1_symbol, token1_address, fee_tier, created_at
) VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (pool_id) DO UPDATE SET
    token0_symbol = EXCLUDED.token0_symbol,
    token0_address = EXCLUDED.token0_address,
    -- ... other fields
```

### 3. Data Transformation (DBT)

**Purpose**: Manages comprehensive data warehouse schema with Silver and Gold layers.

**Architecture**: Implements a modern data warehouse pattern with two layers:
- **🥈 Silver Layer**: Raw data staging tables for ingested protocol data
- **🏆 Gold Layer**: Dimension and fact tables for analytics and reporting

## Silver Layer Models (Raw Data)

### `silver.tokens`
Raw token data ingested from DeFi protocols.
- **network_id** (INT): Chain reference ID
- **address** (TEXT): Token contract address
- **symbol** (TEXT): Token ticker symbol
- **decimals** (INT): Token decimal places
- **src_protocol** (TEXT): Protocol name (uniswap, curve, balancer)
- **src_version** (TEXT): Protocol version (v2, v3, v4)
- **ingested_at** (TIMESTAMP): Data ingestion timestamp

### `silver.pools_all`
Raw pool data from various DeFi protocols.
- **network_id** (INT): Chain reference ID
- **src_protocol** (TEXT): Protocol name
- **src_version** (TEXT): Protocol version
- **subgraph_id** (TEXT): Source subgraph identifier
- **pool_key** (TEXT): Unique source identifier (address or UID)
- **pool_address** (TEXT): Pool contract address
- **pool_type** (TEXT): Pool type (constant_product, stableswap, etc.)
- **fee_bps** (INT): Swap fee in basis points
- **token_count** (INT): Number of tokens in pool
- **created_at** (TIMESTAMP): Pool creation timestamp

### `silver.pool_tokens_all`
Raw pool token composition data.
- **network_id** (INT): Chain reference ID
- **src_protocol** (TEXT): Protocol name
- **src_version** (TEXT): Protocol version
- **pool_key** (TEXT): Matches pools_all.pool_key
- **position_index** (INT): Token order (0..N)
- **token_address** (TEXT): Token contract address
- **weight** (NUMERIC): Normalized weight if applicable

## Gold Layer Models (Dimensions & Facts)

### Dimension Tables

#### `gold.dim_protocol`
Protocol reference data.
- **protocol_id** (SERIAL): Auto-generated protocol ID
- **name** (TEXT): Protocol name
- **major_version** (TEXT): Major version (v2, v3, v4)
- **subgraph_id** (TEXT): Source subgraph identifier

#### `gold.dim_network`
Network/chain reference data.
- **network_id** (SERIAL): Auto-generated network ID
- **chain_id** (INT): EVM chain ID
- **name** (TEXT): Chain name

#### `gold.dim_token`
Token reference data.
- **token_id** (SERIAL): Auto-generated token ID
- **network_id** (INT): Foreign key to dim_network
- **address** (TEXT): Token contract address
- **symbol** (TEXT): Token symbol
- **decimals** (INT): Token decimals

### Fact Tables

#### `gold.pool_core`
Core pool information.
- **pool_id** (SERIAL): Auto-generated pool ID
- **protocol_id** (INT): Foreign key to dim_protocol
- **network_id** (INT): Foreign key to dim_network
- **pool_address** (TEXT): Pool contract address
- **pool_type** (TEXT): Pool type
- **fee_bps** (INT): Fee in basis points
- **token_count** (INT): Number of tokens in pool
- **created_at** (TIMESTAMP): Pool creation timestamp

#### `gold.pool_tokens`
Pool token composition.
- **pool_id** (INT): Foreign key to pool_core
- **token_id** (INT): Foreign key to dim_token
- **position_index** (INT): Token position in pool
- **weight** (NUMERIC): Token weight in pool

## Data Flow & Relationships

```
TheGraph API → MinIO → silver.* → gold.* → Analytics
                    ↓         ↓
         Raw JSON data    Staging tables
                               ↓
                     Dimension & Fact tables
```

**Key Relationships:**
- `silver.tokens` → `gold.dim_token` (by address + network_id)
- `silver.pools_all` → `gold.pool_core` (by pool_key/pool_address)
- `silver.pool_tokens_all` → `gold.pool_tokens` (by pool_key → pool_core, token_address → dim_token)
- `gold.pool_core` → `gold.dim_protocol` and `gold.dim_network`
- `gold.pool_tokens` → `gold.pool_core` and `gold.dim_token`

## Additional Models

- **`ops_subgraphs.sql`**: Creates and populates the subgraph provider registry
- **`pools.sql`**: Legacy pools table structure (template)

**Provider Registry Includes**:
- Uniswap v2 (uses 'pairs' entity)
- Uniswap v3 (uses 'pools' entity)
- Curve Finance (uses 'pools' entity)
- Balancer v2 (uses 'pools' entity)

### 4. Data Visualization (Streamlit)

**Purpose**: Provides interactive analytics dashboard for pool data.

**Features**:
- **Real-time KPIs**: Total pools, unique tokens, most common fee tiers
- **Interactive Filters**: By token symbols, fee tiers, date ranges
- **Rich Visualizations**:
  - Fee tier distribution charts
  - Top token pairs analysis
  - Pool creation trends over time
  - Cumulative growth metrics
- **Data Table**: Complete pool information with sorting and filtering

## 🔧 Configuration

### Environment Variables

| Variable | Description | Required | Default |
|----------|-------------|----------|---------|
| `GRAPH_GATEWAY_API_KEY` | TheGraph API access key | Yes | - |
| `OPENAI_API_KEY` | OpenAI API key for AI query generation | Yes | - |
| `OPENAI_MODEL` | OpenAI model to use | No | gpt-4 |
| `POSTGRES_DB_WAREHOUSE` | Data warehouse database name | Yes | - |
| `POSTGRES_USER_WAREHOUSE` | Data warehouse username | Yes | - |
| `POSTGRES_PASSWORD_WAREHOUSE` | Data warehouse password | Yes | - |
| `MINIO_ROOT_USER` | MinIO root username | No | minio |
| `MINIO_ROOT_PASSWORD` | MinIO root password | No | minio12345 |
| `STREAMLIT_PORT` | Streamlit app port | No | 8501 |

### Adding New DeFi Protocols

1. **Update the provider registry** in `dbt/models/ops_subgraphs.sql`:
   ```sql
   union all

   select
       'new-protocol' as provider_code,
       'New Protocol Name' as provider_name,
       1 as chain_id,
       'https://gateway.thegraph.com/api/[api-key]/subgraphs/id/...' as subgraph_url,
       'pools' as pools_entity_hint,
       true as is_active,
       now() as created_at,
       now() as updated_at
   ```

2. **Re-run DBT to update the registry**:
   ```bash
   docker-compose exec dbt dbt run --select ops_subgraphs
   ```

3. **Trigger the ingestion DAG**:
   ```bash
   docker-compose exec airflow-cli airflow dags trigger thegraph_pools_to_minio
   ```

## 📈 Monitoring & Operations

### Health Checks

All services include health checks:
- **Airflow**: API server, scheduler, DAG processor, workers
- **PostgreSQL**: Database connectivity
- **Redis**: Message broker ping
- **MinIO**: Storage API health

### Logs

- **Airflow Logs**: Available in `airflow/logs/` and Airflow UI
- **DBT Logs**: Available in `dbt/logs/dbt.log`
- **Application Logs**: Via `docker-compose logs -f [service_name]`

### Performance Tuning

- **Airflow Scheduler**: Configured with 30s DAG scan interval, 5s processor poll
- **DBT**: 4 threads for parallel execution
- **MinIO**: Object storage with efficient partitioning
- **PostgreSQL**: Connection pooling and indexing strategies

## 🛠️ Development

### Running Individual Services

```bash
# Airflow only
docker-compose up airflow-apiserver airflow-scheduler

# Database only
docker-compose up postgres postgres-datawarehouse

# Streamlit only
docker-compose up streamlit-app
```

### DAG Development

1. **Add new DAG** in `airflow/dags/`
2. **Test DAG parsing**:
   ```bash
   docker-compose exec airflow-cli airflow dags list
   ```
3. **Manual DAG execution**:
   ```bash
   docker-compose exec airflow-cli airflow dags trigger <dag_id>
   ```

### DBT Development

```bash
# Access DBT container
docker-compose exec dbt bash

# Run specific models
dbt run --select pools

# Generate documentation
dbt docs generate && dbt docs serve
```

## 🔒 Security Considerations

- **API Keys**: Store in environment variables, never in code
- **Database**: Use strong passwords and limit network access
- **MinIO**: Configure proper access policies
- **Network**: Services communicate via Docker network
- **Data**: Sensitive blockchain data handling

## 🚨 Troubleshooting

### Common Issues

1. **Database Connection Errors**
   - Check environment variables
   - Verify PostgreSQL is healthy: `docker-compose ps postgres`
   - Check connection logs: `docker-compose logs postgres`

2. **DAG Not Appearing**
   - Check DAG syntax: `docker-compose exec airflow-cli python -m py_compile /opt/airflow/dags/<dag_file>.py`
   - Verify imports and dependencies

3. **MinIO Connection Issues**
   - Check MinIO credentials in environment
   - Verify MinIO is accessible: `curl http://localhost:9000/minio/health/live`

4. **Streamlit Not Loading**
   - Check database connectivity from Streamlit
   - Verify `pools` table exists and has data

### Log Analysis

```bash
# View all logs
docker-compose logs

# View specific service logs
docker-compose logs airflow-worker

# Follow logs in real-time
docker-compose logs -f dbt
```

## 📚 Additional Resources

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [DBT Documentation](https://docs.getdbt.com/)
- [TheGraph API](https://thegraph.com/docs/en/)
- [Streamlit Documentation](https://docs.streamlit.io/)
- [MinIO Documentation](https://min.io/docs/)

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Test thoroughly with the full stack
5. Submit a pull request

## 📄 License

This project is licensed under the Apache License 2.0 - see the LICENSE file for details.

---

**Built with modern data engineering practices for the decentralized finance ecosystem.**
