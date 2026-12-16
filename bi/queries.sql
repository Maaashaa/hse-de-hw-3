-- 1. Номинальный ВВП, млрд долл. США

select round(sum(gdp_usd) / 1000000000, 2) as gdp_billion_usd
from dm.country_economics
where year = {{year}}
    [[and {{country}}]];


-- 2. ВВП на душу населения, долл. США

select round(sum(gdp_usd) filter (where population > 0) / nullif(sum(population) filter (where gdp_usd is not null and population > 0), 0), 2) as gdp_per_capita_usd
from dm.country_economics
where year = {{year}}
    [[and {{country}}]];


-- 3. Средний реальный рост ВВП, %

select round(avg(gdp_growth_pct), 2) as avg_gdp_growth_pct
from dm.country_economics
where year = {{year}}
    [[and {{country}}]];


-- 4. Средняя инфляция, %

select round(avg(inflation_pct), 2) as avg_inflation_pct
from dm.country_economics
where year = {{year}}
    [[and {{country}}]];


-- 5. Динамика номинального ВВП по странам

select year,
    country_name,
    round(gdp_usd / 1000000000, 2) as gdp_billion_usd
from dm.country_economics
where year <= {{year}}
    [[and {{country}}]]
order by year, country_name;


-- 6. Топ-10 стран по номинальному ВВП

select country_name,
    round(gdp_usd / 1000000000, 2) as gdp_billion_usd
from dm.country_economics
where year = {{year}}
    and gdp_usd is not null
    [[and {{country}}]]
order by gdp_usd desc, country_name
limit 10;


-- 7. Сравнение макроэкономических показателей стран

select country_name as "Страна",
    year as "Год",
    round(gdp_usd / 1000000000, 2) as "ВВП, млрд долл.",
    round(gdp_per_capita_usd, 2) as "ВВП на душу, долл.",
    population as "Население, чел.",
    round(gdp_growth_pct, 2) as "Рост ВВП, %",
    round(inflation_pct, 2) as "Инфляция, %"
from dm.country_economics
where year = {{year}}
    [[and {{country}}]]
order by gdp_usd desc nulls last, country_name;
