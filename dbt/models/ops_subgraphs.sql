{{ config(
    materialized='table',
    post_hook=[
      "alter table {{ this }} add primary key (provider_code)",
      "create index if not exists idx_ops_subgraphs_chain_id on {{ this }} (chain_id)",
      "create index if not exists idx_ops_subgraphs_is_active on {{ this }} (is_active)",
      "create index if not exists idx_ops_subgraphs_created_at on {{ this }} (created_at)"
    ]
) }}

-- Create the ops_subgraphs table with sample data
-- This replaces the need for separate migrations
select
    'uni-v2' as provider_code,
    'Uniswap v2' as provider_name,
    1 as chain_id,
    'EYCKATKGBKLWvSfwvBjzfCBmGwYNdVkduYXVivCsLRFu' as subgraph_id,
    'pairs' as pools_entity_hint,
    true as is_active,
    now() as created_at,
    now() as updated_at

union all

select
    'uni-v3' as provider_code,
    'Uniswap v3' as provider_name,
    1 as chain_id,
    '4cKy6QQMc5tpfdx8yxfYeb9TLZmgLQe44ddW1G7NwkA6' as subgraph_id,
    'pools' as pools_entity_hint,
    true as is_active,
    now() as created_at,
    now() as updated_at

union all

select
    'uni-v4' as provider_code,
    'Uniswap v4' as provider_name,
    1 as chain_id,
    'DiYPVdygkfjDWhbxGSqAQxwBKmfKnkWQojqeM2rkLb3G' as subgraph_id,
    'pools' as pools_entity_hint,
    true as is_active,
    now() as created_at,
    now() as updated_at

union all

select
    'curve' as provider_code,
    'Curve Finance' as provider_name,
    1 as chain_id,
    '3fy93eAT56UJsRCEht8iFhfi6wjHWXtZ9dnnbQmvFopF' as subgraph_id,
    'pools' as pools_entity_hint,
    true as is_active,
    now() as created_at,
    now() as updated_at

union all

select
    'balancer-v2' as provider_code,
    'Balancer v2' as provider_name,
    1 as chain_id,
    'C4ayEZP2yTXRAB8vSaTrgN4m9anTe9Mdm2ViyiAuV9TV' as subgraph_id,
    'pools' as pools_entity_hint,
    true as is_active,
    now() as created_at,
    now() as updated_at

union all

select
    'sushi-v2' as provider_code,
    'SushiSwap v2' as provider_name,
    1 as chain_id,
    'GyZ9MgVQkTWuXGMSd3LXESvpevE8S8aD3uktJh7kbVmc' as subgraph_id,
    'pools' as pools_entity_hint,
    true as is_active,
    now() as created_at,
    now() as updated_at

union all

select
    'sushi-v3' as provider_code,
    'SushiSwap v3' as provider_name,
    1 as chain_id,
    '5nnoU1nUFeWqtXgbpC54L9PWdpgo7Y9HYinR3uTMsfzs' as subgraph_id,
    'pools' as pools_entity_hint,
    true as is_active,
    now() as created_at,
    now() as updated_at

union all

select
    'bancor-v3' as provider_code,
    'Bancor v3' as provider_name,
    1 as chain_id,
    '4Q4eEMDBjYM8JGsvnWCafFB5wCu6XntmsgxsxwYSnMib' as subgraph_id,
    'pools' as pools_entity_hint,
    true as is_active,
    now() as created_at,
    now() as updated_at