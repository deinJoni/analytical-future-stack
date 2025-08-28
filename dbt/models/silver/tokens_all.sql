{{ config(
    materialized='table',
    schema='silver',
    post_hook=[
      "alter table {{ this }} add primary key (network_id, token_address)",
      "create index if not exists idx_silver_tokens_token_address on {{ this }} (token_address)"
    ]
) }}

select
  cast(null as integer)      as network_id,
  cast(null as text)         as token_address,
  cast(null as text)         as token_symbol,
  cast(null as text)         as token_name,
  cast(null as timestamptz)  as ingested_at
where false
