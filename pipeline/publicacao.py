"""Marts → arquivos que o site lê.

Só roda depois de o dbt passar inteiro, e ainda recusa publicar um resultado que
encolheu. Tudo é escrito ao lado e trocado no fim: o site nunca vê meia publicação.

Formato: colunas em vez de lista de objetos (metade do tamanho) e a série de
30 min do simulador em binário (uint16), que o navegador lê sem interpretar texto.
"""
from __future__ import annotations

import json
import os
import struct
from datetime import date, datetime, timezone

import duckdb

from . import config

# Um mês já fechado pode ser revisto para baixo, mas não sumir.
QUEDA_MAXIMA = 0.10


class PublicacaoRecusada(RuntimeError):
    pass


CONSULTAS = {
    "mensal": """select strftime(mes, '%Y-%m') as mes, fonte, uf, razao,
        round(sum(gerado_mwh) / 1e3, 2) as gerado, round(sum(cortado_mwh) / 1e3, 3) as cortado,
        round(coalesce(sum(cortado_cmo_zero_mwh), 0) / 1e3, 3) as cmo_zero,
        round(coalesce(sum(cortado_sem_cmo_mwh), 0) / 1e3, 3) as sem_cmo
        from mart_mensal group by all having gerado > 0 or cortado > 0 order by 1, 2, 3, 4""",
    "hora": """select strftime(mes, '%Y-%m') as mes, hora, fonte, razao, round(sum(cortado_mwh) / 1e3, 3) as cortado
        from mart_hora where mes >= '2023-01-01' group by all having cortado > 0 order by 1, 2, 3, 4""",
    "dia": """select dia::varchar as dia, fonte, round(cortado_mwh / 1e3, 2) as cortado, round(gerado_mwh / 1e3, 2) as gerado,
        round(carga_media_mw / 1e3, 2) as carga from mart_dia where dia >= '2023-01-01' order by 1, 2""",
    "conjunto": """select ano, fonte, conjunto, uf, round(cortado_mwh / 1e3, 1) as cortado, round(gerado_mwh / 1e3, 1) as gerado
        from mart_conjunto where ano >= 2023 and cortado_mwh > 100 order by ano, cortado_mwh desc""",
    "auditoria": """select ano, fonte, round(erro_proprio, 4) as erro_proprio, round(vies_proprio, 4) as vies_proprio,
        round(erro_ons, 4) as erro_ons, round(vies_ons, 4) as vies_ons, round(oficial_mwh / 1e3, 1) as oficial,
        round(proprio_mwh / 1e3, 1) as proprio, round(cobertura, 3) as cobertura
        from mart_auditoria where ano >= 2023 order by ano, fonte""",
}


def _colunas(con: duckdb.DuckDBPyConnection, sql: str) -> dict:
    r = con.execute(sql)
    nomes = [d[0] for d in r.description]
    linhas = r.fetchall()
    return {n: [linha[i] for linha in linhas] for i, n in enumerate(nomes)}


def total_por_mes(mensal: dict) -> dict[str, float]:
    tot: dict[str, float] = {}
    for mes, v in zip(mensal["mes"], mensal["cortado"], strict=True):
        tot[mes] = tot.get(mes, 0) + v
    return {m: round(v, 1) for m, v in tot.items()}


def comparar(antes: dict[str, float], depois: dict[str, float], hoje: str) -> list[dict]:
    """O que a ONS mudou no passado desde a última publicação.

    O último mês publicado cresce todo dia: isso é dado novo, não revisão.
    """
    if not antes:
        return []
    aberto = max(antes)
    revisoes = []
    for mes, velho in sorted(antes.items()):
        if mes == aberto:
            continue
        novo = depois.get(mes)
        if novo is None or novo < velho * (1 - QUEDA_MAXIMA) - 1:
            raise PublicacaoRecusada(f"{mes} caiu de {velho} para {novo} GWh; conferir a fonte antes de publicar")
        if abs(novo - velho) >= 0.1:
            revisoes.append({"visto_em": hoje, "mes": mes, "antes_gwh": velho, "depois_gwh": novo})
    return revisoes


def _escrever(nome: str, conteudo: bytes) -> str:
    tmp = config.SAIDA / f"{nome}.tmp"
    tmp.write_bytes(conteudo)
    return nome


def _json(obj: object) -> bytes:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")


def publicar() -> dict:
    config.SAIDA.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(config.WAREHOUSE), read_only=True)
    try:
        dados = {nome: _colunas(con, sql) for nome, sql in CONSULTAS.items()}
        serie = con.execute("select instante, energetico_mw, rede_mw from mart_simulador order by instante").fetchall()
        ate, linhas_usina = con.execute(
            "select (select max(instante)::date from int_corte), (select sum(usinas) from int_estimativa)").fetchone()
        usinas, trocas = con.execute(
            "select count(distinct id_usina), count(distinct id_usina) filter (where versao > 1) from int_usina_conjunto").fetchone()
    finally:
        con.close()

    anterior = config.SAIDA / "energia.json"
    antes = total_por_mes(json.loads(anterior.read_text(encoding="utf-8"))["mensal"]) if anterior.exists() else {}
    revisoes = comparar(antes, total_por_mes(dados["mensal"]), date.today().isoformat())

    pico = max(max(e, r) for _, e, r in serie)
    if pico > 65535:
        raise PublicacaoRecusada(f"pico de {pico} MW não cabe em uint16")
    n = len(serie)
    binario = struct.pack(f"<{2 * n}H", *(e for _, e, _ in serie), *(r for _, _, r in serie))
    dados["meta"] = {
        "ate": ate.isoformat(),
        "gerado_em": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "usinas": usinas, "usinas_que_trocaram": trocas, "linhas_usina": int(linhas_usina),
        "serie_inicio": serie[0][0].isoformat(), "serie_n": n,
    }
    for nome in [_escrever("energia.json", _json(dados)), _escrever("serie.bin", binario)]:
        os.replace(config.SAIDA / f"{nome}.tmp", config.SAIDA / nome)

    if revisoes:
        hist = json.loads(config.REVISOES.read_text(encoding="utf-8")) if config.REVISOES.exists() else []
        config.REVISOES.write_text(json.dumps((hist + revisoes)[-500:], indent=1), encoding="utf-8")
    return {"dado_ate": ate.isoformat(), "meses_revisados": len(revisoes),
            "kb_publicados": round(sum((config.SAIDA / f).stat().st_size for f in ("energia.json", "serie.bin")) / 1e3)}
