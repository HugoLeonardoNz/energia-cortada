with corte as (
    select instante::date as dia, fonte, sum(cortado_mwh) as cortado_mwh, sum(gerado_mwh) as gerado_mwh
    from {{ ref('int_corte') }} group by all
),
carga as (
    select instante::date as dia, avg(carga_mw) as carga_media_mw, count(*) as horas
    from {{ ref('stg_ons__balanco') }} where subsistema = 'SIN' group by 1
)
select dia, isodow(dia) as dia_semana, fonte, cortado_mwh, gerado_mwh,
    case when horas = 24 then carga_media_mw end as carga_media_mw
from corte left join carga using (dia)
