-- Série de 30 min do país inteiro, sem buraco: entrada do simulador de bateria.
with grade as (
    select unnest(generate_series(timestamp '2025-01-01', (select max(instante) from {{ ref('int_corte') }}), interval 30 minute)) as instante
),
corte as (
    select instante,
        sum(cortado_mwh) filter (where razao = 'ENE') * 2 as energetico_mw,
        sum(cortado_mwh) filter (where razao <> 'ENE') * 2 as rede_mw
    from {{ ref('int_corte') }} where instante >= '2025-01-01' group by 1
)
select instante, round(coalesce(energetico_mw, 0))::int as energetico_mw, round(coalesce(rede_mw, 0))::int as rede_mw
from grade left join corte using (instante) order by instante
