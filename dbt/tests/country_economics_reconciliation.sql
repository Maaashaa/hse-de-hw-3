with gdp as (

    select
        country_code,
        year,
        value as gdp_usd
    from {{ source('ods', 'economic_indicators') }}
    where indicator_code = 'NY.GDP.MKTP.CD'
        and year between 2000 and 2024

),

population as (

    select
        country_code,
        year,
        value as population
    from {{ source('ods', 'economic_indicators') }}
    where indicator_code = 'SP.POP.TOTL'
        and year between 2000 and 2024

),

expected as (

    select
        g.country_code,
        g.year,
        g.gdp_usd,
        p.population,
        case
            when p.population > 0
            then g.gdp_usd / p.population
        end as gdp_per_capita_usd
    from gdp g
    left join population p
        using (country_code, year)

)

select
    coalesce(m.country_code, e.country_code) as country_code,
    coalesce(m.year, e.year) as year,
    m.gdp_per_capita_usd as actual_value,
    e.gdp_per_capita_usd as expected_value
from {{ ref('country_economics') }} m
full join expected e
    using (country_code, year)
where m.country_code is null
    or e.country_code is null
    or m.gdp_usd is distinct from e.gdp_usd
    or m.population is distinct from e.population
    or round(m.gdp_per_capita_usd, 8)
        is distinct from round(e.gdp_per_capita_usd, 8)
