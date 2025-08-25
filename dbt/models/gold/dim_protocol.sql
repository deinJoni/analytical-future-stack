{{ config(
    materialized='table',
    schema='gold',
    post_hook=[
      "alter table {{ this }} add primary key (protocol_id)",
      "create index if not exists idx_gold_dim_protocol_name on {{ this }} (name)",
      "create index if not exists idx_gold_dim_protocol_major_version on {{ this }} (major_version)",
      "create index if not exists idx_gold_dim_protocol_subgraph_id on {{ this }} (subgraph_id)",
      "create unique index if not exists idx_gold_dim_protocol_unique on {{ this }} (name, major_version)"
    ]
) }}

select
  cast(null as integer)       as protocol_id,
  cast(null as text)         as name,
  cast(null as text)         as major_version,
  cast(null as text)         as subgraph_id
where false
