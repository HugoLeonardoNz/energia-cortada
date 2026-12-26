{{ config(severity='warn') }}
-- Fonte independente: a geração eólica somada dos conjuntos contra o balanço do sistema, por ano cheio.
-- O balanço inclui usinas pequenas que não entram na apuração de corte, então só pode ser maior ou perto.
with a as (select year(instante) as ano, sum(gerado_mwh) as v from {{ ref('int_corte') }} where fonte = 'eolica' group by 1),
b as (select year(instante) as ano, sum(eolica_mw) as v from {{ ref('stg_ons__balanco') }} where subsistema = 'SIN' group by 1)
select a.ano, a.v / b.v as razao from a join b using (ano) where a.ano between 2022 and year(current_date) - 1 and a.v / b.v not between 0.9 and 1.02
