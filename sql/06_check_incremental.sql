select
    count(*) as total_rows,
    count(distinct (country_code, year)) as unique_keys
from dm.country_economics;

select
    country_code,
    year,
    round(gdp_usd / 1000000000, 2) as gdp_billion_usd,
    population,
    round(gdp_per_capita_usd, 2) as gdp_per_capita_usd,
    source_loaded_at,
    xmin::text as row_version
from dm.country_economics
where country_code = 'USA'
    and year = 2023;

select
    count(*) as unaffected_rows,
    md5(string_agg(row_to_json(t)::text, ',' order by country_code, year)) as data_hash,
    md5(string_agg(xmin::text, ',' order by country_code, year)) as versions_hash
from dm.country_economics t
where not (country_code = 'USA' and year = 2023);
