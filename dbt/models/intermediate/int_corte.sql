-- Quanto foi cortado em cada conjunto × meia hora, refeito a partir das parcelas.
-- Regra (RO-AO.BR.13): só há corte onde a ONS impôs limite; vale referência final − geração, nunca negativo.
-- O campo pronto da ONS entra só no teste `corte_confere_com_campo_oficial`.
select
    c.fonte, c.id_conjunto, c.conjunto, c.subsistema, c.uf, c.instante,
    c.geracao_mw * 0.5 as gerado_mwh,
    case when c.limite_mw is not null
        then greatest(coalesce(c.referencia_final_mw, 0) - c.geracao_mw, 0) * 0.5
        else 0 end as cortado_mwh,
    c.limite_mw is not null as restrita,
    -- A ONS só fixa a referência final quando o limite de fato segurou a usina.
    c.referencia_final_mw is not null as apurada,
    c.razao,
    m.cmo
from {{ ref('stg_ons__corte') }} c
left join {{ ref('stg_ons__cmo') }} m using (subsistema, instante)
