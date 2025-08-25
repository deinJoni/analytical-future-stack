{{ config(
    materialized='table',
    schema='silver',
    post_hook=[
      "alter table {{ this }} add primary key (network_id, pool_key)",
      "create index if not exists idx_silver_pools_all_network_id on {{ this }} (network_id)",
      "create index if not exists idx_silver_pools_all_pool_key on {{ this }} (pool_key)",
      "create index if not exists idx_silver_pools_all_pool_address on {{ this }} (pool_address)",
      "create index if not exists idx_silver_pools_all_src_protocol on {{ this }} (src_protocol)",
      "create index if not exists idx_silver_pools_all_src_version on {{ this }} (src_version)",
      "create index if not exists idx_silver_pools_all_subgraph_id on {{ this }} (subgraph_id)",
      "create index if not exists idx_silver_pools_all_created_at on {{ this }} (created_at)"
    ]
) }}

select
  cast(null as integer)      as network_id,
  cast(null as text)         as src_protocol,
  cast(null as text)         as src_version,
  cast(null as text)         as subgraph_id,
  cast(null as text)         as pool_key,
  cast(null as text)         as pool_address,
  cast(null as text)         as pool_type,
  cast(null as integer)      as fee_bps,
  cast(null as integer)      as token_count,
  cast(null as timestamptz)  as created_at
where false
