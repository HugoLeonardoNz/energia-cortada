select id_conjunto, instante from {{ ref('int_corte') }} group by all having count(*) > 1
