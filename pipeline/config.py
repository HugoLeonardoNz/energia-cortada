"""Onde as coisas ficam e quais conjuntos da ONS entram."""
from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
DADOS = Path(os.environ.get("EC_DADOS", RAIZ / "data"))
BRONZE = DADOS / "bronze"
MANIFESTO = DADOS / "estado" / "manifesto.json"
WAREHOUSE = DADOS / "warehouse.duckdb"

# Saídas versionadas no git: o que o site e o painel de saúde leem.
SAIDA = RAIZ / "saida"
RUN_LOG = RAIZ / "observabilidade" / "run_log.json"
REVISOES = RAIZ / "observabilidade" / "revisoes.json"

URL_BUCKET = "https://ons-aws-prod-opendata.s3.amazonaws.com"


@dataclass(frozen=True)
class Conjunto:
    nome: str
    padrao: re.Pattern[str]
    ano_inicial: int
    colunas: frozenset[str]
    """Contrato: coluna que o dbt usa. Faltou uma, a carga para antes de trocar a bronze."""


def _c(nome: str, arquivo: str, ano: int, colunas: str) -> Conjunto:
    return Conjunto(nome, re.compile(rf"^dataset/{nome}/{arquivo}_(\d{{4}})(?:_\d{{2}})?\.parquet\Z"),
                    ano, frozenset(colunas.split()))


_CORTE = ("id_subsistema id_estado nom_usina id_ons din_instante val_geracao val_geracaolimitada "
          "val_disponibilidade val_geracaoreferencia val_geracaoreferenciafinal cod_razaorestricao "
          "cod_origemrestricao")
_DETALHE = ("id_subsistema id_estado nom_usina id_ons ceg id_ons_conjuntousina nom_conjuntousina "
            "din_instante val_geracaoreferencia val_geracaoverificada val_geracaoreferenciafinal "
            "nom_origemgeracaoreferencia flg_geracaorestrita val_disponibilidade")

CONJUNTOS = [
    _c("restricao_coff_eolica_tm", "RESTRICAO_COFF_EOLICA", 2021, _CORTE),
    _c("restricao_coff_fotovoltaica_tm", "RESTRICAO_COFF_FOTOVOLTAICA", 2024, _CORTE),
    _c("restricao_coff_eolica_detail_tm", "RESTRICAO_COFF_EOLICA_DETAIL", 2021,
       _DETALHE + " val_ventoverificado flg_dadoventoinvalido"),
    _c("restricao_coff_fotovoltaica_detail_tm", "RESTRICAO_COFF_FOTOVOLTAICA_DETAIL", 2024,
       _DETALHE + " val_irradianciaverificado flg_dadoirradianciainvalido"),
    _c("balanco_energia_subsistema_ho", "BALANCO_ENERGIA_SUBSISTEMA", 2021,
       "id_subsistema din_instante val_gerhidraulica val_gertermica val_gereolica val_gersolar val_carga"),
    _c("cmo_tm", "CMO_SEMIHORARIO", 2021, "id_subsistema din_instante val_cmo"),
]
