-- Positive control of the generic test `finite` (ODP-166): run its own macro
-- on planted values and fail unless it returns exactly NaN, +infinity and
-- -infinity, and lets 0.5 and NULL pass.
with planted as (
  select x
  from (
    values nan(), infinity(), -infinity(), 0.5, cast(null as double)
  ) as t (x)
),

caught as (
  {{ test_finite('planted', 'x') }}
)

select 'finite missed or over-caught a planted value' as problem
where (select count(*) from caught) <> 3
   or (select count_if(is_nan(value)) from caught) <> 1
   or (select count_if(value = infinity()) from caught) <> 1
   or (select count_if(value = -infinity()) from caught) <> 1
