select
    batch_id,
    batch_order,
    row_num,
    country_code,
    country_name,
    indicator_code,
    indicator_name,
    case
        when year_text ~ '^[0-9]{4}$'
        then year_text::smallint
    end as year,
    case
        when value_type = 'number'
        then value_text::numeric
    end as value,
    source_updated_at
from {{ ref('economic_indicators_parsed') }}
