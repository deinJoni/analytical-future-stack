{{ config(
    materialized='table',
    schema='gold',
    post_hook=[
      "alter table {{ this }} add primary key (token_id)",
      "create index if not exists idx_gold_dim_token_network_id on {{ this }} (network_id)",
      "create index if not exists idx_gold_dim_token_address on {{ this }} (address)",
      "create index if not exists idx_gold_dim_token_symbol on {{ this }} (symbol)",
      "create unique index if not exists idx_gold_dim_token_unique on {{ this }} (network_id, address)"
    ]
) }}

select
  cast(null as integer)       as token_id,
  cast(null as integer)      as network_id,
  cast(null as text)         as address,
  cast(null as text)         as symbol,
  cast(null as integer)      as decimals
where false
