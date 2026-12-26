-- A conta refeita tem que bater, linha a linha, com o campo que a ONS publica.
select * from (
    select s.id_conjunto, s.instante, c.cortado_mwh, s.oficial_nao_realizada_mw * 0.5 as oficial
    from {{ ref('stg_ons__corte') }} s join {{ ref('int_corte') }} c using (id_conjunto, instante)
) where abs(cortado_mwh - coalesce(oficial, 0)) > 0.01
