-- Custo marginal de operação por meia hora. A fonte entrega como texto.
select
    trim(id_subsistema) as subsistema,
    din_instante::timestamp as instante,
    val_cmo::double as cmo
from {{ bronze('cmo_tm') }}
