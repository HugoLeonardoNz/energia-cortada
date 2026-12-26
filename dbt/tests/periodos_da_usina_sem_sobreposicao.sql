select a.id_usina from {{ ref('int_usina_conjunto') }} a join {{ ref('int_usina_conjunto') }} b
  on a.id_usina = b.id_usina and a.versao < b.versao and a.ultimo_dia >= b.valido_de
