{{ config(severity='warn') }}
-- Dia sem custo marginal publicado: o corte fica fora do valor em R$. Alerta acima de 2% no mês.
select mes, sum(cortado_sem_cmo_mwh) / sum(cortado_mwh) as fracao from {{ ref('mart_mensal') }}
where mes >= '2025-01-01' group by 1 having fracao > 0.02
