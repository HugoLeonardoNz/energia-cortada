-- Curva de potência própria: para cada usina, quanto da disponibilidade ela entrega em cada faixa de vento ou sol.
-- Aprende SÓ com meia hora sem corte e medida válida. Uma curva por ano e por dobra (semana par/ímpar).
-- Média, não mediana: o alvo é energia somada, e a mediana puxava o total 3,7% para baixo (2026).
select
    id_usina, year(instante) as ano, {{ dobra('instante') }} as dobra, faixa,
    least(avg(geracao_mw / disponibilidade_mw), {{ var('curva_teto') }}) as fator,
    count(*) as amostras
from {{ ref('stg_ons__usina') }}
where not restrita and medida_valida and disponibilidade_mw > 0.5
  and geracao_mw >= 0 and geracao_mw <= disponibilidade_mw * 1.2
group by all
having count(*) >= {{ var('curva_minimo') }}
