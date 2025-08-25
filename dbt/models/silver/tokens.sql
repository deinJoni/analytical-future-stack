{{ config(
    materialized='table',
    schema='silver',
    post_hook=[
      "alter table {{ this }} add primary key (network_id, address)",
      "create index if not exists idx_silver_tokens_network_id on {{ this }} (network_id)",
      "create index if not exists idx_silver_tokens_address on {{ this }} (address)",
      "create index if not exists idx_silver_tokens_symbol on {{ this }} (symbol)",
      "create index if not exists idx_silver_tokens_ingested_at on {{ this }} (ingested_at)"
    ]
) }}

select
  cast(null as integer)      as network_id,
  cast(null as text)         as address,
  cast(null as text)         as symbol,
  cast(null as integer)      as decimals,
  cast(null as text)         as src_protocol,
  cast(null as text)         as src_version,
  cast(null as timestamptz)  as ingested_at
where false
