-- Usina × meia hora. `recurso` é o que move a usina: vento (m/s) ou irradiância (W/m²).
{% set fontes = [
    ('eolica', 'restricao_coff_eolica_detail_tm', 'val_ventoverificado', 'flg_dadoventoinvalido', 0.5),
    ('solar', 'restricao_coff_fotovoltaica_detail_tm', 'val_irradianciaverificado', 'flg_dadoirradianciainvalido', 50),
] %}
{% for fonte, conjunto, recurso, invalido, passo in fontes %}
select
    '{{ fonte }}' as fonte,
    trim(id_ons) as id_usina,
    trim(nom_usina) as usina,
    trim(ceg) as ceg,
    -- Usina que opera sozinha não tem conjunto: ela é o próprio conjunto.
    coalesce(nullif(trim(id_ons_conjuntousina), ''), trim(id_ons)) as id_conjunto,
    din_instante::timestamp as instante,
    {{ recurso }}::double as recurso,
    round({{ recurso }}::double / {{ passo }})::smallint as faixa,
    val_geracaoverificada::double as geracao_mw,
    val_geracaoreferencia::double as referencia_mw,
    val_disponibilidade::double as disponibilidade_mw,
    flg_geracaorestrita = 1 as restrita,
    coalesce({{ invalido }}, 1) = 0 and coalesce(flg_disponibilidade_invalida, 1) = 0 as medida_valida,
    trim(nom_origemgeracaoreferencia) in ('Curva', 'Irradiância') as referencia_por_curva
from {{ bronze(conjunto) }}
{% if not loop.last %}union all{% endif %}
{% endfor %}
