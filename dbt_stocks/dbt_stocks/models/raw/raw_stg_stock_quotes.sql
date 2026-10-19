select 
    v:c::number(18,4) as current_price,
    v:d::number(18,4) as change_amount,
    v:dp::number(18,4) as change_percent,
    v:h::number(18,4) as day_high,
    v:l::number(18,4) as day_low,
    v:o::number(18,4) as day_open,
    v:pc::number(18,4) as prev_close,
    to_timestamp(v:t::number) as market_timestamp,
    v:symbol::string as symbol,
    to_timestamp(v:fetched_at::number) as fetched_at,
    filename,
    file_row_number,
    loaded_at
from {{source('raw', 'stocks_quotes_raw')}}

