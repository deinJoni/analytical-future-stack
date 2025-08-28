{{ config(
    materialized='table',
    schema='silver',
    post_hook=[
      "alter table {{ this }} add primary key (network_id, pool_address, token_address)",
      "create index if not exists idx_silver_pool_tokens_all_network_id on {{ this }} (network_id)",
      "create index if not exists idx_silver_pool_tokens_all_pool_address on {{ this }} (pool_address)",
      "create index if not exists idx_silver_pool_tokens_all_token_address on {{ this }} (token_address)",
    ]
) }}

select
  cast(null as integer)      as network_id,
  cast(null as text)         as protocol_code,
  cast(null as text)         as protocol_name,
  cast(null as text)         as pool_address,
  cast(null as text)         as token_address,
  cast(null as text)         as token_symbol,
  cast(null as text)         as token_name,
  cast(null as integer)      as position_index,
  cast(null as timestamptz)  as created_at
where false
