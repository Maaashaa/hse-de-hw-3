{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['country_code', 'year'],
    schema='dm',
    post_hook=[
        "create unique index if not exists country_economics_key_idx on {{ this }} (country_code, year)",
        "create index if not exists country_economics_top10_idx on {{ this }} (year, gdp_usd desc, country_name) where gdp_usd is not null"
    ]
) }}

with source_data as (
    select *
    from {{ source('ods', 'economic_indicators') }}
    where indicator_code in (
        'NY.GDP.MKTP.CD',
        'NY.GDP.MKTP.KD.ZG',
        'SP.POP.TOTL',
        'FP.CPI.TOTL.ZG'
    )
        and year between 2000 and 2024

),

changed_keys as (
    select distinct
        s.country_code,
        s.year
    from source_data s

    {% if is_incremental() %}

    left join {{ this }} m
        using (country_code, year)
    where m.country_code is null
        or s.loaded_at > m.source_loaded_at

    {% endif %}

),

aggregated as (
    select
        s.country_code,
        max(s.country_name) as country_name,
        s.year,
        max(s.value) filter (where s.indicator_code = 'NY.GDP.MKTP.CD') as gdp_usd,
        max(s.value) filter (where s.indicator_code = 'NY.GDP.MKTP.KD.ZG') as gdp_growth_pct,
        max(s.value) filter (where s.indicator_code = 'SP.POP.TOTL')::bigint as population,
        max(s.value) filter (where s.indicator_code = 'FP.CPI.TOTL.ZG') as inflation_pct,
        max(s.loaded_at) as source_loaded_at
    from source_data s
    join changed_keys k
        using (country_code, year)
    group by
        s.country_code,
        s.year

)

select
    country_code,
    country_name,
    year,
    gdp_usd,
    gdp_growth_pct,
    population,
    inflation_pct,
    case
        when population > 0
        then gdp_usd / population
    end as gdp_per_capita_usd,
    source_loaded_at
from aggregated
