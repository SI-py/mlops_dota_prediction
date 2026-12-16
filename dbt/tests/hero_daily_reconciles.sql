-- Every canonical match contributes exactly 10 hero observations and 5 wins.
select 1 as mismatch
where (select sum(games) from {{ ref('hero_daily') }})
    != 10 * (select count() from {{ ref('completed_matches') }})
   or (select sum(wins) from {{ ref('hero_daily') }})
    != 5 * (select count() from {{ ref('completed_matches') }})
