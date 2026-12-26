import json

import duckdb
import pytest

from pipeline import config, ingestao
from pipeline.ingestao import ContratoQuebrado, Objeto, ler_listagem, no_escopo, validar
from pipeline.publicacao import PublicacaoRecusada, comparar

CMO = next(c for c in config.CONJUNTOS if c.nome == "cmo_tm")
EOLICA = next(c for c in config.CONJUNTOS if c.nome == "restricao_coff_eolica_tm")

XML = """<?xml version="1.0"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<Contents><Key>dataset/cmo_tm/CMO_SEMIHORARIO_2026.parquet</Key><LastModified>2026-12-25T22:01:12.000Z</LastModified>
<ETag>"abc-2"</ETag><Size>10</Size></Contents><NextContinuationToken>t1</NextContinuationToken></ListBucketResult>"""


def _parquet(caminho, sql):
    duckdb.connect().execute(f"COPY ({sql}) TO '{caminho.as_posix()}' (FORMAT parquet)")
    return caminho


def test_listagem_le_etag_tamanho_e_continuacao():
    objetos, token = ler_listagem(XML)
    assert objetos == [Objeto("dataset/cmo_tm/CMO_SEMIHORARIO_2026.parquet", "abc-2", 10, "2026-12-25T22:01:12.000Z")]
    assert token == "t1"


def test_escopo_ignora_outros_formatos_e_anos_antigos():
    nomes = ["CMO_SEMIHORARIO_2020.parquet", "CMO_SEMIHORARIO_2026.parquet", "CMO_SEMIHORARIO_2026.csv"]
    objetos = [Objeto(f"dataset/cmo_tm/{n}", "e", 1, "") for n in nomes]
    assert [o.arquivo for o in no_escopo(CMO, objetos)] == ["CMO_SEMIHORARIO_2026.parquet"]


def test_conjunto_nao_confunde_corte_com_detalhamento():
    detalhe = Objeto("dataset/restricao_coff_eolica_tm/RESTRICAO_COFF_EOLICA_DETAIL_2026_10.parquet", "e", 1, "")
    with pytest.raises(ContratoQuebrado):
        no_escopo(EOLICA, [detalhe])


def test_coluna_que_sumiu_para_a_carga(tmp_path):
    a = _parquet(tmp_path / "a.parquet", "select 'NE' id_subsistema, now() din_instante")
    with pytest.raises(ContratoQuebrado, match="val_cmo"):
        validar(a, CMO, a.stat().st_size)


def test_arquivo_cortado_no_meio_e_recusado(tmp_path):
    a = _parquet(tmp_path / "a.parquet", "select 'NE' id_subsistema, now() din_instante, '1' val_cmo")
    tamanho = a.stat().st_size
    a.write_bytes(a.read_bytes()[:-20])
    with pytest.raises(ContratoQuebrado):
        validar(a, CMO, tamanho)
    with pytest.raises(ContratoQuebrado, match="ilegível"):
        validar(a, CMO, tamanho - 20)


def _fonte_falsa(monkeypatch, tmp_path, etags):
    """Bucket de mentira com dois anos de CMO; devolve a lista do que foi baixado."""
    monkeypatch.setattr(config, "BRONZE", tmp_path / "bronze")
    monkeypatch.setattr(config, "MANIFESTO", tmp_path / "estado" / "m.json")
    monkeypatch.setattr(config, "CONJUNTOS", [CMO])
    baixados = []

    def listar(_):
        return [Objeto(f"dataset/cmo_tm/CMO_SEMIHORARIO_{a}.parquet", e, 1, "2026") for a, e in etags.items()]

    def baixar(c, o):
        if o.etag == "quebra":
            raise ContratoQuebrado("ruim")
        baixados.append(o.arquivo)
        d = config.BRONZE / c.nome / o.arquivo
        d.parent.mkdir(parents=True, exist_ok=True)
        d.write_bytes(b"x")
        return 5

    monkeypatch.setattr(ingestao, "listar", listar)
    monkeypatch.setattr(ingestao, "_baixar", baixar)
    return baixados


def test_so_baixa_o_que_mudou_e_marca_revisao(monkeypatch, tmp_path):
    etags = {2025: "a", 2026: "b"}
    baixados = _fonte_falsa(monkeypatch, tmp_path, etags)
    assert ingestao.ingerir().revisados == []
    baixados.clear()
    assert ingestao.ingerir().pulados == 2 and baixados == []
    etags[2025] = "a2"
    r = ingestao.ingerir()
    assert baixados == ["CMO_SEMIHORARIO_2025.parquet"] == r.revisados


def test_falha_no_meio_guarda_o_que_deu_certo(monkeypatch, tmp_path):
    _fonte_falsa(monkeypatch, tmp_path, {2025: "a", 2026: "quebra"})
    with pytest.raises(RuntimeError, match="1 arquivo"):
        ingestao.ingerir()
    m = json.loads(config.MANIFESTO.read_text(encoding="utf-8"))
    assert list(m) == ["dataset/cmo_tm/CMO_SEMIHORARIO_2025.parquet"]


def test_revisao_do_passado_e_registrada_e_mes_aberto_nao():
    r = comparar({"2026-10": 100.0, "2026-11": 50.0}, {"2026-10": 104.0, "2026-11": 80.0, "2026-12": 9.0}, "hoje")
    assert r == [{"visto_em": "hoje", "mes": "2026-10", "antes_gwh": 100.0, "depois_gwh": 104.0}]


def test_mes_que_encolheu_demais_nao_publica():
    with pytest.raises(PublicacaoRecusada):
        comparar({"2026-10": 100.0, "2026-11": 50.0}, {"2026-10": 60.0, "2026-11": 50.0}, "hoje")
