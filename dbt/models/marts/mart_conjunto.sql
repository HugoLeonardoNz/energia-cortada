select year(instante) as ano, fonte, id_conjunto, arg_max(conjunto, instante) as conjunto, arg_max(uf, instante) as uf,
    sum(cortado_mwh) as cortado_mwh, sum(gerado_mwh) as gerado_mwh,
    sum(cortado_mwh) / nullif(sum(cortado_mwh) + sum(gerado_mwh), 0) as fracao_cortada,
    sum(cortado_mwh) filter (where razao = 'ENE') as energetica_mwh
from {{ ref('int_corte') }} group by ano, fonte, id_conjunto
