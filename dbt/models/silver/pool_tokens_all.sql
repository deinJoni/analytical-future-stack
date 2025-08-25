{{ config(
    materialized='table',
    schema='silver',
    post_hook=[
      "alter table {{ this }} add primary key (network_id, pool_key, position_index)",
      "create index if not exists idx_silver_pool_tokens_all_network_id on {{ this }} (network_id)",
      "create index if not exists idx_silver_pool_tokens_all_pool_key on {{ this }} (pool_key)",
      "create index if not exists idx_silver_pool_tokens_all_token_address on {{ this }} (token_address)",
      "create index if not exists idx_silver_pool_tokens_all_src_protocol on {{ this }} (src_protocol)",
      "create index if not exists idx_silver_pool_tokens_all_src_version on {{ this }} (src_version)"
    ]
) }}

select
  cast(null as integer)      as network_id,
  cast(null as text)         as src_protocol,
  cast(null as text)         as src_version,
  cast(null as text)         as pool_key,
  cast(null as integer)      as position_index,
  cast(null as text)         as token_address,
  cast(null as numeric)      as weight
where false
