-- Balanço horário do sistema: fonte independente dos arquivos de corte.
select
    trim(id_subsistema) as subsistema,
    din_instante::timestamp as instante,
    val_gerhidraulica::double as hidro_mw,
    val_gertermica::double as termica_mw,
    val_gereolica::double as eolica_mw,
    val_gersolar::double as solar_mw,
    val_carga::double as carga_mw
from {{ bronze('balanco_energia_subsistema_ho') }}
