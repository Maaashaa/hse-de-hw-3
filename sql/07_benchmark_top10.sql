\echo Query result and warm-up
select
    country_name,
    round(gdp_usd/1000000000,2) as gdp_billion_usd
from dm.country_economics
where year = 2023
    and gdp_usd is not null
order by gdp_usd desc, country_name
limit 10;

\echo Measurement 1

explain (analyze, buffers, timing off)
select
    country_name,
    round(gdp_usd/1000000000,2) as gdp_billion_usd
from dm.country_economics
where year = 2023
    and gdp_usd is not null
order by gdp_usd desc, country_name
limit 10;

\echo Measurement 2
\g

\echo Measurement 3
\g

\echo Measurement 4
\g

\echo Measurement 5
\g
