with latest_day as(
    select cast(max(market_timestamp) as date) as max_day
    from {{ ref('cleaning_stock_quotes') }}
),

latest_prices as (
    select
        symbol,
        avg(current_price) as avg_price
    from {{ ref('cleaning_stock_quotes') }}
    join latest_day ld
        on cast(market_timestamp as date) = ld.max_day
    group by symbol
),

--absolute + relative volatility across all data
all_time_volatility as (
    select 
        symbol,
        stddev(current_price) as volatility,
        stddev(current_price) / nullif(avg(current_price), 0) as relative_volatility
    from {{ ref('cleaning_stock_quotes') }}
    group by symbol
)

select 
    lp.symbol,
    lp.avg_price,
    v.volatility,
    v.relative_volatility
from latest_prices lp
join all_time_volatility v
    on lp.symbol = v.symbol
order by lp.symbol