-- Estimativa própria por conjunto × meia hora, sempre FORA da amostra:
-- a semana par usa a curva aprendida nas ímpares e vice-versa.
select
    u.fonte, u.id_conjunto, u.instante,
    bool_or(u.restrita) as restrita,
    sum(u.geracao_mw) as geracao_mw,
    sum(c.fator * u.disponibilidade_mw) as estimativa_mw,
    sum(u.referencia_mw) as referencia_ons_mw,
    count(*) as usinas,
    count(*) filter (where c.fator is not null and u.medida_valida) as usinas_com_curva,
    count(*) filter (where u.referencia_por_curva and u.referencia_mw is not null) as usinas_com_referencia
from {{ ref('stg_ons__usina') }} u
left join {{ ref('int_curva_potencia') }} c
  on c.id_usina = u.id_usina and c.ano = year(u.instante) and c.faixa = u.faixa
 and c.dobra = 1 - {{ dobra('u.instante') }}
group by all
