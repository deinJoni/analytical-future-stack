{{ config(
    materialized='table',
    post_hook=[
      "alter table {{ this }} add primary key (pool_id)",
      "create index if not exists idx_pools_created_at on {{ this }} (created_at)"
    ]
) }}
select
  cast(null as text)        as pool_id,
  cast(null as text)        as token0_symbol,
  cast(null as text)        as token0_address,
  cast(null as text)        as token1_symbol,
  cast(null as text)        as token1_address,
  cast(null as integer)     as fee_tier,
  cast(null as timestamptz) as created_at
where false