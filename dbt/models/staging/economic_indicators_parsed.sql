select
    r.batch_id,
    b.batch_order,
    r.row_num,
    r.payload ->> 'countryiso3code' as country_code,
    r.payload #>> '{country,value}' as country_name,
    r.payload #>> '{indicator,id}' as indicator_code,
    r.payload #>> '{indicator,value}' as indicator_name,
    r.payload ->> 'date' as year_text,
    r.payload ->> 'value' as value_text,
    jsonb_typeof(r.payload -> 'value') as value_type,
    b.source_updated_at
from {{ source('raw', 'economic_indicators_raw') }} r
join {{ source('metadata', 'batch_inputs') }} b
    on r.batch_id = b.batch_id
