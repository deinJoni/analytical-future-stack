{{ config(
    materialized='table',
    schema='silver',
    post_hook=[
      "alter table {{ this }} add primary key (network_id, pool_address)",
      "create index if not exists idx_silver_pools_all_network_id on {{ this }} (network_id)",
      "create index if not exists idx_silver_pools_all_pool_address on {{ this }} (pool_address)",
      "create index if not exists idx_silver_pools_all_subgraph_id on {{ this }} (subgraph_id)",
      "create index if not exists idx_silver_pools_all_created_at on {{ this }} (created_at)"
    ]
) }}

select
  cast(null as integer)      as network_id,
  cast(null as text)         as protocol_code,
  cast(null as text)         as protocol_name,
  cast(null as text)         as subgraph_id,
  cast(null as text)         as pool_address,
  cast(null as timestamptz)  as created_at
where false
