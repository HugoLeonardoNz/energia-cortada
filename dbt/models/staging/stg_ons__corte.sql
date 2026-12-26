-- Conjunto × meia hora, eólica e solar no mesmo formato.
-- Os valores de potência são MW médios da meia hora: energia (MWh) = MW × 0,5.
{% set fontes = [('eolica', 'restricao_coff_eolica_tm'), ('solar', 'restricao_coff_fotovoltaica_tm')] %}
{% for fonte, conjunto in fontes %}
select
    '{{ fonte }}' as fonte,
    trim(id_ons) as id_conjunto,
    trim(nom_usina) as conjunto,
    trim(id_subsistema) as subsistema,
    trim(id_estado) as uf,
    din_instante::timestamp as instante,
    val_geracao::double as geracao_mw,
    val_geracaolimitada::double as limite_mw,
    val_disponibilidade::double as disponibilidade_mw,
    val_geracaoreferencia::double as referencia_mw,
    val_geracaoreferenciafinal::double as referencia_final_mw,
    nullif(trim(cod_razaorestricao), '') as razao,
    val_geracaonaorealizadaapuradafinal::double as oficial_nao_realizada_mw
from {{ bronze(conjunto) }}
{% if not loop.last %}union all{% endif %}
{% endfor %}
