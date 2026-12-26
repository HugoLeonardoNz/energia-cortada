"""Refaz os números publicados por outro caminho e compara.

    python auditoria.py

Lê só a bronze e os arquivos que vão para o site: não usa dbt nem o warehouse.
O pipeline calcula o corte por referência final − geração; aqui ele vem do campo pronto
que a ONS manda para a liquidação. São dois caminhos para o mesmo número.
Sai com código 1 se algo não bater.
"""
from __future__ import annotations

import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

import duckdb
import numpy as np

RAIZ = Path(__file__).resolve().parent
PUB = json.loads((RAIZ / "saida" / "energia.json").read_text(encoding="utf-8"))
B = (RAIZ / "data" / "bronze").as_posix()
RES: list[dict] = []
# O DuckDB pega até 80% da memória por conexão. No PC, três ao mesmo tempo travavam tudo: lá roda uma por vez, com teto.
NUVEM = bool(os.environ.get("CI"))
CONFIG = {"threads": 4} if NUVEM else {"threads": 4, "memory_limit": "2GB"}


def confere(item: str, publicado: float, refeito: float, folga: float = 0.0) -> None:
    ok = abs(publicado - refeito) <= folga + 1e-9
    RES.append({"item": item, "publicado": publicado, "refeito": round(float(refeito), 4), "folga": folga, "ok": bool(ok)})


def pq(pasta: str, ano: int | str = "") -> str:
    return f"read_parquet('{B}/{pasta}/*{f'_{ano}_*' if ano else ''}.parquet', union_by_name=true)"


def maior_diferenca(tabela: str, chaves: list[str], refeito: dict, medidas: list[str]) -> float:
    t = PUB[tabela]
    pior, vistos = 0.0, set()
    for i in range(len(t[chaves[0]])):
        k = tuple(t[c][i] for c in chaves)
        vistos.add(k)
        pior = max([pior, *(abs(t[m][i] - v) for m, v in zip(medidas, refeito.get(k, [1e9] * len(medidas)), strict=True))])
    # O que existe na fonte e não foi publicado também conta como diferença.
    return max([pior, *(max(v) for k, v in refeito.items() if k not in vistos)])


def corte(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(f"""create table c as
        select fonte, id, nome, uf, t, strftime(t, '%Y-%m') as mes, g / 2000 as g, coalesce(o, 0) / 2000 as o, r, sub from (
            select 'eolica' as fonte, trim(id_ons) as id, trim(nom_usina) as nome, trim(id_estado) as uf, din_instante::timestamp as t, val_geracao::double as g,
                val_geracaonaorealizadaapuradafinal::double as o, coalesce(nullif(trim(cod_razaorestricao), ''), 'SEM') as r, trim(id_subsistema) as sub from {pq('restricao_coff_eolica_tm')}
            union all
            select 'solar', trim(id_ons), trim(nom_usina), trim(id_estado), din_instante::timestamp, val_geracao::double,
                val_geracaonaorealizadaapuradafinal::double, coalesce(nullif(trim(cod_razaorestricao), ''), 'SEM'), trim(id_subsistema) from {pq('restricao_coff_fotovoltaica_tm')})""")  # noqa: S608 caminho e colunas fixos no código, sem entrada externa

    def d(sql: str, n: int) -> dict:
        return {tuple(r[:n]): r[n:] for r in con.execute(sql).fetchall()}

    confere("Meia hora × conjunto repetida na fonte", 0, con.execute("select count(*) - count(distinct (fonte, id, t)) from c").fetchone()[0])
    t = PUB["mensal"]
    for ano in ("2023", "2024", "2025", "2026"):
        confere(f"Cortado em {ano} (GWh)", round(sum(v for m, v in zip(t["mes"], t["cortado"], strict=True) if m.startswith(ano)), 1),
                con.execute(f"select sum(o) from c where year(t) = {ano}").fetchone()[0], 0.2)  # noqa: S608 caminho e colunas fixos no código, sem entrada externa
    ini = PUB["mensal"]["mes"][0]
    confere("Mês × fonte × UF × motivo: maior diferença (GWh)", 0, maior_diferenca("mensal", ["mes", "fonte", "uf", "razao"],
            d(f"select mes, fonte, uf, r, sum(g), sum(o) from c where mes >= '{ini}' group by all having sum(g) > 0.005 or sum(o) > 0.0005", 4), ["gerado", "cortado"]), 0.02)  # noqa: S608 caminho e colunas fixos no código, sem entrada externa
    confere("Mês × hora × motivo: maior diferença (GWh)", 0, maior_diferenca("hora", ["mes", "hora", "fonte", "razao"],
            d("select mes, hour(t), fonte, r, sum(o) from c where t >= '2023-01-01' group by all having sum(o) > 0.0005", 4), ["cortado"]), 0.002)
    confere("Dia × fonte: maior diferença (GWh)", 0, maior_diferenca("dia", ["dia", "fonte"],
            d("select t::date::varchar, fonte, sum(o), sum(g) from c where t >= '2023-01-01' group by all", 2), ["cortado", "gerado"]), 0.02)
    refeito = {(a, f, round(o, 1), round(g, 1)) for a, f, _, o, g in con.execute(
        "select year(t), fonte, id, sum(o), sum(g) from c where t >= '2023-01-01' group by all having sum(o) > 0.1").fetchall()}
    cj = PUB["conjunto"]
    publicado = set(zip(cj["ano"], cj["fonte"], cj["cortado"], cj["gerado"], strict=True))
    perto = sum(1 for a, f, o, g in publicado if not any((a, f, round(o + x, 1), round(g + y, 1)) in refeito for x in (0, .1, -.1) for y in (0, .1, -.1)))
    confere("Conjuntos de usinas que não batem", 0, perto)
    confere("Conjuntos de usinas: quantidade", len(cj["ano"]), len(con.execute("select 1 from c where t >= '2023-01-01' group by year(t), fonte, id having sum(o) > 0.1").fetchall()))

    carga = dict(con.execute(f"""select din_instante::date::varchar, avg(val_carga::double) / 1000 from {pq('balanco_energia_subsistema_ho')}
        where trim(id_subsistema) = 'SIN' and din_instante::timestamp >= '2023-01-01' group by 1 having count(*) = 24""").fetchall())  # noqa: S608 caminho e colunas fixos no código, sem entrada externa
    dia = PUB["dia"]
    confere("Carga do país por dia: maior diferença (GW)", 0, max(abs(v - carga[x]) for x, v in zip(dia["dia"], dia["carga"], strict=True) if v is not None), 0.006)

    zero = d(f"""select c.mes, c.fonte, c.uf, c.r, coalesce(sum(o) filter (where cmo <= 1), 0), coalesce(sum(o) filter (where cmo is null), 0)
        from c left join (select trim(id_subsistema) as sub, din_instante::timestamp as t, val_cmo::double as cmo from {pq('cmo_tm')}) m using (sub, t) group by all""", 4)  # noqa: S608 caminho e colunas fixos no código, sem entrada externa
    confere("Corte com custo de até R$ 1: maior diferença (GWh)", 0, maior_diferenca("mensal", ["mes", "fonte", "uf", "razao"],
            {k: v for k, v in zero.items() if max(v) > 0.0005}
            | {k: zero[k] for k in zip(t["mes"], t["fonte"], t["uf"], t["razao"], strict=True)}, ["cmo_zero", "sem_cmo"]), 0.002)

    n = PUB["meta"]["serie_n"]
    serie = np.frombuffer((RAIZ / "saida" / "serie.bin").read_bytes(), "<u2")
    ene, rede = np.zeros(n), np.zeros(n)
    for i, e, r in con.execute("""select date_diff('minute', timestamp '2025-01-01', t) // 30, coalesce(sum(o) filter (where r = 'ENE'), 0) * 2000,
            coalesce(sum(o) filter (where r <> 'ENE'), 0) * 2000 from c where t >= '2025-01-01' group by 1""").fetchall():
        ene[i], rede[i] = e, r
    confere("Série do simulador: maior diferença (MW)", 0, max(np.abs(serie[:n] - ene).max(), np.abs(serie[n:] - rede).max()), 0.51)


def estimativa(so: str) -> None:
    """A curva própria, refeita com histograma em numpy: índice inteiro no lugar de join."""
    con = duckdb.connect(config=CONFIG)
    A = PUB["auditoria"]
    for fonte, pasta, rec, inv, passo in (("eolica", "restricao_coff_eolica_detail_tm", "val_ventoverificado", "flg_dadoventoinvalido", 0.5),
                                          ("solar", "restricao_coff_fotovoltaica_detail_tm", "val_irradianciaverificado", "flg_dadoirradianciainvalido", 50)):
        if fonte != so:
            continue
        for ano in sorted({a for a, f in zip(A["ano"], A["fonte"], strict=True) if f == fonte}):
            r = con.execute(f"""select dense_rank() over (order by trim(id_ons))::int - 1 as u,
                    dense_rank() over (order by coalesce(nullif(trim(id_ons_conjuntousina), ''), trim(id_ons)), din_instante::timestamp)::int - 1 as k,
                    (date_diff('day', date '2021-01-04', din_instante::date) // 7 % 2)::int as dobra,
                    coalesce(round({rec}::double / {passo}), -1)::int as faixa, coalesce(val_geracaoverificada::double, 'nan'::double) as g, coalesce(val_disponibilidade::double, 'nan'::double) as d,
                    coalesce(val_geracaoreferencia::double, 'nan'::double) as ref, coalesce(flg_geracaorestrita, -1)::int as marca,
                    coalesce({inv}, 1) = 0 and coalesce(flg_disponibilidade_invalida, 1) = 0 as valida,
                    coalesce(trim(nom_origemgeracaoreferencia) in ('Curva', 'Irradiância'), false) as curva,
                from {pq(pasta, ano)} where year(din_instante::timestamp) = {ano}""").fetchnumpy()  # noqa: S608 caminho e colunas fixos no código, sem entrada externa
            r = {k: np.asarray(v) for k, v in r.items()}
            # Sem medição ou sem a marca de corte, a meia hora não serve para medir erro: ausente não é zero.
            r["restr"], sabida = r["marca"] == 1, r["marca"] >= 0
            faixa = r["faixa"] + 1
            larg = int(faixa.max()) + 1
            cel = (r["u"] * 2 + r["dobra"]) * larg + faixa
            with np.errstate(invalid="ignore", divide="ignore"):
                aprende = sabida & ~r["restr"] & r["valida"] & (r["d"] > 0.5) & (r["g"] >= 0) & (r["g"] <= 1.2 * r["d"]) & (faixa > 0)
                tam = (int(r["u"].max()) + 1) * 2 * larg
                qtd = np.bincount(cel[aprende], minlength=tam)
                fator = np.where(qtd >= 8, np.minimum(np.bincount(cel[aprende], (r["g"] / r["d"])[aprende], minlength=tam) / qtd, 1.05), np.nan)
            outra = (r["u"] * 2 + 1 - r["dobra"]) * larg + faixa
            fx = np.where(faixa > 0, fator[outra], np.nan)
            nk = int(r["k"].max()) + 1
            soma = lambda v, nk=nk, k=r["k"]: np.bincount(k, v, minlength=nk)  # noqa: E731
            completo = (soma(~(np.isfinite(fx) & r["valida"])) == 0) & (soma(~(r["curva"] & np.isfinite(r["ref"]))) == 0)
            restr = soma(r["restr"]) > 0
            g, e, o = soma(np.nan_to_num(r["g"])), soma(np.nan_to_num(fx * r["d"])), soma(np.nan_to_num(r["ref"]))
            livre = completo & ~restr & (soma(sabida) > 0) & (soma(np.isfinite(r["g"])) > 0)
            i = next(i for i in range(len(A["ano"])) if (A["ano"][i], A["fonte"][i]) == (ano, fonte))
            confere(f"{fonte} {ano}: erro da minha curva", A["erro_proprio"][i], np.abs(e - g)[livre].sum() / g[livre].sum(), 0.0002)
            confere(f"{fonte} {ano}: erro da ONS", A["erro_ons"][i], np.abs(o - g)[livre].sum() / g[livre].sum(), 0.0002)
            # Cortado, só onde a ONS apurou, no mesmo conjunto × meia hora.
            conj = "eolica" if fonte == "eolica" else "fotovoltaica"
            ap = con.execute(f"""with k as (select distinct coalesce(nullif(trim(id_ons_conjuntousina), ''), trim(id_ons)) as id, din_instante::timestamp as t from {pq(pasta, ano)} where year(din_instante::timestamp) = {ano}),
                n as (select id, t, row_number() over (order by id, t) - 1 as k from k)
                select n.k, coalesce(x.val_geracaonaorealizadaapuradafinal::double, 0) as o from n join {pq(f'restricao_coff_{conj}_tm', ano)} x on trim(x.id_ons) = n.id and x.din_instante::timestamp = n.t
                where x.val_geracaoreferenciafinal is not null""").fetchnumpy()  # noqa: S608 caminho e colunas fixos no código, sem entrada externa
            k = np.asarray(ap["k"])
            usa = completo[k]
            confere(f"{fonte} {ano}: cortado pela ONS na comparação (GWh)", A["oficial"][i], np.asarray(ap["o"])[usa].sum() / 2000, 0.2)
            confere(f"{fonte} {ano}: cortado pela minha curva (GWh)", A["proprio"][i], np.maximum(e - g, 0)[k][usa].sum() / 2000, 0.2)
            # Solta o ano antes de carregar o próximo: dois anos juntos na memória passam de 6 GB.
            del r, soma, sabida, faixa, cel, aprende, outra, fx, completo, restr, g, e, o, livre, ap, k, usa


def main() -> int:
    with ThreadPoolExecutor(3 if NUVEM else 1) as ex:
        for t in [ex.submit(corte, duckdb.connect(config=CONFIG)), ex.submit(estimativa, "eolica"), ex.submit(estimativa, "solar")]:
            t.result()
    RES.sort(key=lambda x: x["item"].startswith(("eolica", "solar")))
    for x in RES:
        print(f"{'ok   ' if x['ok'] else 'FALHA'} {x['item']:<56} publicado {x['publicado']:>12,.4f}   refeito {x['refeito']:>12,.4f}")
    bons = sum(x["ok"] for x in RES)
    print(f"\n{bons} de {len(RES)} conferências bateram")
    (RAIZ / "observabilidade" / "auditoria.json").write_text(json.dumps(
        {"feita_em": date.today().isoformat(), "conferencias": len(RES), "bateram": bons, "itens": RES}, ensure_ascii=False, indent=1), encoding="utf-8")
    return 0 if bons == len(RES) else 1


if __name__ == "__main__":
    sys.exit(main())
