select date_trunc('month', instante)::date as mes, fonte, subsistema, uf, coalesce(razao, 'SEM') as razao,
    sum(gerado_mwh) as gerado_mwh, sum(cortado_mwh) as cortado_mwh,
    sum(cortado_mwh * cmo) as valor_cmo,
    sum(cortado_mwh) filter (where cmo <= {{ var('cmo_quase_zero') }}) as cortado_cmo_zero_mwh,
    sum(cortado_mwh) filter (where cmo is null) as cortado_sem_cmo_mwh
from {{ ref('int_corte') }} group by all
