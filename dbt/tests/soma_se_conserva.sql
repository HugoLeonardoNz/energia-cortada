-- Nenhum mart pode ganhar ou perder energia em relação à fonte.
with f as (select sum(oficial_nao_realizada_mw) * 0.5 as v from {{ ref('stg_ons__corte') }}),
m as (
    select 'mensal' as mart, sum(cortado_mwh) as v from {{ ref('mart_mensal') }}
    union all select 'hora', sum(cortado_mwh) from {{ ref('mart_hora') }}
    union all select 'dia', sum(cortado_mwh) from {{ ref('mart_dia') }}
    union all select 'conjunto', sum(cortado_mwh) from {{ ref('mart_conjunto') }}
)
select m.* from m, f where abs(m.v - f.v) > 1
