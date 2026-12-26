-- Mapa de calor: mês × hora do dia.
select date_trunc('month', instante)::date as mes, hour(instante) as hora, fonte, coalesce(razao, 'SEM') as razao,
    sum(cortado_mwh) as cortado_mwh
from {{ ref('int_corte') }} group by all
