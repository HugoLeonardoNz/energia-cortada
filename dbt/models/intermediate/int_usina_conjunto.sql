-- Dimensão tipo 2: em que conjunto cada usina estava, e quando.
-- Usina muda de conjunto (nova subestação, venda). Somar o passado pelo conjunto
-- de hoje jogaria corte antigo no lugar errado. Construída dos próprios registros:
-- cada troca de conjunto abre um período novo (ilhas consecutivas).
with dias as (
    select fonte, id_usina, id_conjunto, instante::date as dia, any_value(usina) as usina, any_value(ceg) as ceg
    from {{ ref('stg_ons__usina') }}
    where extract(hour from instante) = 12 and extract(minute from instante) = 0
    group by all
),
marcado as (
    select *, case when id_conjunto is distinct from
        lag(id_conjunto) over (partition by id_usina order by dia) then 1 else 0 end as trocou
    from dias
),
ilhas as (
    select *, sum(trocou) over (partition by id_usina order by dia rows unbounded preceding) as versao from marcado
),
periodos as (
    select fonte, id_usina, versao, any_value(id_conjunto) as id_conjunto, any_value(usina) as usina,
           any_value(ceg) as ceg, min(dia) as valido_de, max(dia) as ultimo_dia
    from ilhas group by all
)
select *, lead(valido_de) over (partition by id_usina order by versao) as valido_ate,
       valido_ate is null as atual
from periodos
