select
    country_code,
    year,
    count(*) as row_count
from {{ ref('country_economics') }}
group by
    country_code,
    year
having
    count(*) <> 1
    or country_code is null
    or year is null
    or count(country_name) <> count(*)
    or count(source_loaded_at) <> count(*)
    or year not between 2000 and 2024
