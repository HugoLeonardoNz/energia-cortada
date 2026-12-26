"""ONS → bronze, baixando só o que mudou.

A ONS revisa mês passado: o arquivo de outubro pode ser reescrito em dezembro.
Por isso a decisão de baixar não é "mês novo", é o ETag de cada arquivo na
listagem do bucket. Mudou o ETag, baixa de novo e o mês inteiro é substituído.

Um arquivo só entra na bronze depois de: tamanho igual ao da listagem, rodapé
Parquet legível, linhas > 0 e todas as colunas do contrato. A troca é atômica;
se qualquer checagem falhar, a versão anterior continua no lugar.
"""
from __future__ import annotations

import json
import os
import re
import time
import xml.etree.ElementTree as ET  # noqa: S405 fonte fixa (bucket da ONS) e DTD recusada abaixo
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

import duckdb
import requests

from . import config
from .config import Conjunto

PARALELO = 6
TENTATIVAS = 4


class ContratoQuebrado(RuntimeError):
    """O arquivo da fonte não é o que o pipeline sabe ler."""


@dataclass(frozen=True)
class Objeto:
    chave: str
    etag: str
    tamanho: int
    modificado: str

    @property
    def arquivo(self) -> str:
        return self.chave.rsplit("/", 1)[-1]


@dataclass
class Resultado:
    baixados: list[str] = field(default_factory=list)
    revisados: list[str] = field(default_factory=list)
    pulados: int = 0
    bytes_baixados: int = 0
    linhas_bronze: int = 0
    fonte_modificada: str = ""


def _get(url: str, **kw) -> requests.Response:
    for tentativa in range(TENTATIVAS):
        try:
            r = requests.get(url, timeout=(10, 120), **kw)
            if r.status_code < 500:
                r.raise_for_status()
                return r
        except (requests.ConnectionError, requests.Timeout):
            if tentativa == TENTATIVAS - 1:
                raise
        time.sleep(2 ** tentativa)
    raise RuntimeError(f"a fonte respondeu erro {TENTATIVAS} vezes: {url}")


def ler_listagem(xml: str) -> tuple[list[Objeto], str | None]:
    if "<!DOCTYPE" in xml:
        raise ContratoQuebrado("listagem com DTD")
    raiz = ET.fromstring(xml)  # noqa: S314 DTD recusada acima
    ns = {"s": raiz.tag.split("}")[0].strip("{")}
    objetos = [
        Objeto(c.findtext("s:Key", "", ns), c.findtext("s:ETag", "", ns).strip('"'),
               int(c.findtext("s:Size", "0", ns)), c.findtext("s:LastModified", "", ns))
        for c in raiz.findall("s:Contents", ns)
    ]
    return objetos, raiz.findtext("s:NextContinuationToken", None, ns)


def listar(conjunto: Conjunto) -> list[Objeto]:
    todos: list[Objeto] = []
    params = {"list-type": "2", "prefix": f"dataset/{conjunto.nome}/"}
    while True:
        objetos, token = ler_listagem(_get(config.URL_BUCKET + "/", params=params).text)
        todos += objetos
        if not token:
            break
        params = {**params, "continuation-token": token}
    return no_escopo(conjunto, todos)


def no_escopo(conjunto: Conjunto, objetos: list[Objeto]) -> list[Objeto]:
    escolhidos = []
    for o in objetos:
        m = conjunto.padrao.match(o.chave)
        if m and int(m.group(1)) >= conjunto.ano_inicial:
            escolhidos.append(o)
    if not escolhidos:
        raise ContratoQuebrado(f"{conjunto.nome}: nenhum arquivo no padrão esperado; a ONS mudou o nome?")
    return escolhidos


def validar(arquivo: Path, conjunto: Conjunto, tamanho: int) -> int:
    """Linhas do arquivo, ou ContratoQuebrado."""
    if arquivo.stat().st_size != tamanho:
        raise ContratoQuebrado(f"{arquivo.name}: {arquivo.stat().st_size} bytes, esperado {tamanho}")
    con = duckdb.connect()
    try:
        colunas = {r[0] for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(arquivo)]).fetchall()}
        linhas = con.execute("SELECT count(*) FROM read_parquet(?)", [str(arquivo)]).fetchone()[0]
    except duckdb.Error as exc:
        raise ContratoQuebrado(f"{arquivo.name}: Parquet ilegível ({exc})") from exc
    finally:
        con.close()
    faltam = conjunto.colunas - colunas
    if faltam:
        raise ContratoQuebrado(f"{arquivo.name}: faltam colunas {sorted(faltam)}")
    if not linhas:
        raise ContratoQuebrado(f"{arquivo.name}: vazio")
    return linhas


def _baixar(conjunto: Conjunto, o: Objeto) -> int:
    destino = config.BRONZE / conjunto.nome / o.arquivo
    destino.parent.mkdir(parents=True, exist_ok=True)
    tmp = destino.with_suffix(".tmp")
    try:
        with _get(f"{config.URL_BUCKET}/{o.chave}", stream=True) as r, tmp.open("wb") as f:
            for bloco in r.iter_content(1 << 20):
                f.write(bloco)
        linhas = validar(tmp, conjunto, o.tamanho)
        os.replace(tmp, destino)
    finally:
        tmp.unlink(missing_ok=True)
    return linhas


def _ler_manifesto() -> dict:
    if config.MANIFESTO.exists():
        return json.loads(config.MANIFESTO.read_text(encoding="utf-8"))
    return {}


def _gravar_manifesto(m: dict) -> None:
    config.MANIFESTO.parent.mkdir(parents=True, exist_ok=True)
    tmp = config.MANIFESTO.with_suffix(".tmp")
    tmp.write_text(json.dumps(m, indent=1, sort_keys=True), encoding="utf-8")
    os.replace(tmp, config.MANIFESTO)


def ingerir(forcar: bool = False) -> Resultado:
    manifesto = _ler_manifesto()
    res = Resultado()
    fila: list[tuple[Conjunto, Objeto]] = []
    for conjunto in config.CONJUNTOS:
        for o in listar(conjunto):
            res.fonte_modificada = max(res.fonte_modificada, o.modificado)
            antes = manifesto.get(o.chave)
            existe = (config.BRONZE / conjunto.nome / o.arquivo).exists()
            if antes and existe and antes["etag"] == o.etag and not forcar:
                res.pulados += 1
            else:
                fila.append((conjunto, o))
                if antes:
                    res.revisados.append(o.arquivo)

    erros = []
    with ThreadPoolExecutor(PARALELO) as pool:
        futuros = [(o, pool.submit(_baixar, c, o)) for c, o in fila]
        for o, fut in futuros:
            try:
                linhas = fut.result()
            except Exception as exc:  # noqa: BLE001 — guarda o que deu certo e falha no fim
                erros.append(f"{o.arquivo}: {exc}")
                continue
            manifesto[o.chave] = {"etag": o.etag, "linhas": linhas, "bytes": o.tamanho, "modificado": o.modificado}
            res.baixados.append(o.arquivo)
            res.bytes_baixados += o.tamanho
    # O que baixou fica registrado mesmo com erro no meio: a próxima execução continua daqui.
    _gravar_manifesto(manifesto)
    if erros:
        raise RuntimeError(f"{len(erros)} arquivo(s) falharam: " + " | ".join(erros)[:800])
    res.linhas_bronze = sum(v["linhas"] for v in manifesto.values())
    return res


def rotulo_mes(arquivo: str) -> str | None:
    m = re.search(r"_(\d{4})_(\d{2})\.parquet\Z", arquivo)
    return f"{m.group(1)}-{m.group(2)}" if m else None
