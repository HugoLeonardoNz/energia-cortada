-- O número oficial se sustenta? Mesmas meias horas para os dois lados.
with e as (
    select x.*, year(x.instante) as ano
    from {{ ref('int_estimativa') }} x
    -- Só conjunto completo: usina sem curva faria a soma parecer menor do que é.
    where usinas_com_curva = usinas and usinas_com_referencia = usinas
),
livre as (
    select ano, fonte, count(*) as meias_horas_livres,
        sum(abs(estimativa_mw - geracao_mw)) / sum(geracao_mw) as erro_proprio,
        sum(estimativa_mw - geracao_mw) / sum(geracao_mw) as vies_proprio,
        sum(abs(referencia_ons_mw - geracao_mw)) / sum(geracao_mw) as erro_ons,
        sum(referencia_ons_mw - geracao_mw) / sum(geracao_mw) as vies_ons
    from e where not restrita group by all
),
corte as (
    select e.ano, e.fonte, count(*) as meias_horas_cortadas,
        sum(c.cortado_mwh) as oficial_mwh,
        sum(greatest(e.estimativa_mw - e.geracao_mw, 0) * 0.5) as proprio_mwh
    from e join {{ ref('int_corte') }} c using (id_conjunto, instante)
    where c.apurada group by all
),
total as (select year(instante) as ano, fonte, sum(cortado_mwh) as total_mwh from {{ ref('int_corte') }} group by all)
select l.*, c.* exclude (ano, fonte), c.oficial_mwh / nullif(t.total_mwh, 0) as cobertura
from livre l join corte c using (ano, fonte) join total t using (ano, fonte)
