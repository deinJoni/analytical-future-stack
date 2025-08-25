{{ config(
    materialized='table',
    schema='gold',
    post_hook=[
      "alter table {{ this }} add primary key (pool_id, token_id, position_index)",
      "create index if not exists idx_gold_pool_tokens_pool_id on {{ this }} (pool_id)",
      "create index if not exists idx_gold_pool_tokens_token_id on {{ this }} (token_id)",
      "create index if not exists idx_gold_pool_tokens_position_index on {{ this }} (position_index)"
    ]
) }}

select
  cast(null as integer)      as pool_id,
  cast(null as integer)      as token_id,
  cast(null as integer)      as position_index,
  cast(null as numeric)      as weight
where false
