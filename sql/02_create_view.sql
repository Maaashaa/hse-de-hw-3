create or replace view stg.economic_indicators_typed as
select
    r.batch_id,
    b.batch_order,
    r.row_num,
    r.payload ->> 'countryiso3code' as country_code,
    r.payload #>> '{country,value}' as country_name,
    r.payload #>> '{indicator,id}' as indicator_code,
    r.payload #>> '{indicator,value}' as indicator_name,
    (r.payload ->> 'date')::smallint as year,
    (r.payload ->> 'value')::numeric as value,
    b.source_updated_at
from stg.economic_indicators_raw r
join etl.batch_inputs b
    on r.batch_id = b.batch_id;
