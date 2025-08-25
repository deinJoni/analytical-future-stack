{{ config(
    materialized='table',
    schema='gold',
    post_hook=[
      "alter table {{ this }} add primary key (network_id)",
      "create index if not exists idx_gold_dim_network_chain_id on {{ this }} (chain_id)",
      "create index if not exists idx_gold_dim_network_name on {{ this }} (name)",
      "create unique index if not exists idx_gold_dim_network_chain_id_unique on {{ this }} (chain_id)"
    ]
) }}

select
  cast(null as integer)       as network_id,
  cast(null as integer)      as chain_id,
  cast(null as text)         as name
where false
