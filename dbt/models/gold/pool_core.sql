{{ config(
    materialized='table',
    schema='gold',
    post_hook=[
      "alter table {{ this }} add primary key (pool_id)",
      "create index if not exists idx_gold_pool_core_protocol_id on {{ this }} (protocol_id)",
      "create index if not exists idx_gold_pool_core_network_id on {{ this }} (network_id)",
      "create index if not exists idx_gold_pool_core_pool_address on {{ this }} (pool_address)",
      "create index if not exists idx_gold_pool_core_pool_type on {{ this }} (pool_type)",
      "create index if not exists idx_gold_pool_core_created_at on {{ this }} (created_at)",
      "create unique index if not exists idx_gold_pool_core_unique on {{ this }} (protocol_id, network_id, pool_address)"
    ]
) }}

select
  cast(null as integer)       as pool_id,
  cast(null as integer)      as protocol_id,
  cast(null as integer)      as network_id,
  cast(null as text)         as pool_address,
  cast(null as text)         as pool_type,
  cast(null as integer)      as fee_bps,
  cast(null as integer)      as token_count,
  cast(null as timestamptz)  as created_at
where false
