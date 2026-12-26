select instante from (select instante, lag(instante) over (order by instante) as antes from {{ ref('mart_simulador') }})
where antes is not null and instante <> antes + interval 30 minute
