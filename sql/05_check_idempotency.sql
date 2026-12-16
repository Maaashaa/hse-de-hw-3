select
    'ODS' as layer,
    count(*) as total_rows,
    md5(
        string_agg(
            row_to_json(t)::text,
            ',' order by country_code, indicator_code, year
        )
    ) as data_hash
from ods.economic_indicators t

union all

select
    'DM' as layer,
    count(*) as total_rows,
    md5(
        string_agg(
            row_to_json(t)::text,
            ',' order by country_code, year
        )
    ) as data_hash
from dm.country_economics t;
