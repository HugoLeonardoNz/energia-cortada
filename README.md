# Energia cortada

![ci](https://github.com/HugoLeonardoNz/energia-cortada/actions/workflows/ci.yml/badge.svg)
![pipeline](https://github.com/HugoLeonardoNz/energia-cortada/actions/workflows/pipeline.yml/badge.svg)

Quanto vento e sol o Brasil manda desligar, quando, onde, por quê, e o que uma bateria salvaria. Pipeline sobre o dado aberto da ONS: **124,6 milhões de linhas**, 204 arquivos, 1.657 usinas medidas a cada 30 minutos desde outubro de 2021.

Painel: **[hugonazario.com/energia](https://hugonazario.com/energia/)** · Autor: **Hugo Nazário**

[![Painel](docs/painel.png)](https://hugonazario.com/energia/)

| O que o dado mostrou (25/12/2026) | |
|---|---|
| Energia cortada em 2025 | **23,5 TWh** |
| Energia cortada em 2026, até 24/12 | **28,9 TWh**, 17,0% do que poderia ter sido gerado |
| Motivo principal em 2026 | sobra de energia, **72%** |
| Domingo contra dia útil em 2026 | **2,0×** mais corte |
| Minha estimativa contra a oficial, 2025 e 2026 | entre **−8,0%** e **+1,9%** |

## Caminho do dado

```
ONS (bucket S3 público)
   │  compara o ETag de cada arquivo; baixa só o que mudou, 6 por vez
   ▼
bronze/   Parquet como veio, depois de conferir tamanho, leitura, linhas e colunas
   ▼
dbt + DuckDB
   staging        eólica e solar no mesmo formato, tipos, chaves limpas
   intermediate   corte por conjunto × 30 min · histórico usina × conjunto (SCD 2)
                  curva de potência por usina · estimativa própria fora da amostra
   marts          mês, hora, dia, conjunto, auditoria, série do simulador
   │  16 testes de dado
   ▼
saida/    energia.json (404 KB) e serie.bin (139 KB) ──► site estático
```

A execução inteira, sem download, leva cerca de um minuto num PC comum.

## O que foi difícil

**O passado muda.** A ONS reescreve meses já publicados. "Baixar só o mês novo" deixaria o histórico errado sem ninguém notar. A decisão é por ETag, arquivo a arquivo, e o que mudou nos meses fechados fica em `observabilidade/revisoes.json`.

**Usina troca de conjunto.** 289 das 1.657 usinas já mudaram de conjunto (o grupo que divide o ponto de conexão). `int_usina_conjunto` reconstrói os períodos a partir dos próprios registros. As somas usam o conjunto que a usina tinha naquela meia hora; ligar o passado ao cadastro de hoje jogaria corte antigo no lugar errado.

**Energia cortada não se mede, se estima.** A ONS calcula uma "geração de referência". Para saber se dá para confiar, refiz a conta: a curva que liga vento (faixas de 0,5 m/s) ou irradiância (50 W/m²) à geração, por usina e por ano, aprendida só nas meias horas sem corte. Semana par estima semana ímpar e vice-versa, então a avaliação é sempre fora da amostra.

| | Erro da ONS | Erro da minha curva | Cortado, ONS (GWh) | Cortado, minha conta (GWh) |
|---|---|---|---|---|
| Eólica 2025 | 13,5% | 10,7% | 10.073 | 10.267 |
| Solar 2025 | 18,9% | 19,0% | 3.235 | 3.283 |
| Eólica 2026 | 14,3% | 13,2% | 12.537 | 11.532 |
| Solar 2026 | 13,6% | 14,1% | 5.446 | 5.253 |

Erro: soma das diferenças absolutas ÷ geração real, por conjunto × 30 min, só onde não houve corte.

**Média ou mediana.** A primeira versão da curva usava mediana, que resiste melhor a medição ruim, mas puxava o total 3,7% para baixo na eólica de 2026. Como o alvo é energia somada, a média é a escolha certa. Ela não zera o viés: na eólica de 2026 ainda sobram −3,0%.

## Auditoria

[`auditoria.py`](auditoria.py) refaz os números publicados a partir da bronze, sem dbt nem warehouse. O corte vem do campo que a ONS manda para a liquidação (o pipeline calcula por referência − geração), e a curva própria é refeita com histograma em numpy. São **41 conferências, todas batendo**. Roda no pipeline semanal, e se uma falhar nada é publicado.

O perfil da base, antes de modelar: nenhuma meia hora repetida em 17 milhões de linhas de conjunto, nenhum dia faltando, todo corte com motivo. Em 2023 há 42.288 medições de geração ausentes, que ficam fora da conta de erro em vez de virar zero.

## Limites

- A comparação usa só conjuntos com medição válida em todas as usinas: 55% a 63% da energia cortada em 2025 e 2026.
- Em 2023 e 2024 minha estimativa fica 11% a 21% acima da oficial, com bem menos corte para comparar.
- O anemômetro lê diferente com a turbina parada. Nenhuma das duas contas corrige isso.
- O simulador de bateria é um teto: não considera a rede entre a bateria e a usina, nem custo. A bateria não descarrega enquanto houver qualquer corte no país.
- O custo marginal não é publicado em alguns dias. O teste `cmo_cobre_o_corte` avisa quando isso passa de 2% do mês.

## Rodar

```bash
python -m venv .venv && .venv/Scripts/activate      # Linux/mac: source .venv/bin/activate
pip install -r requirements.txt
python -m pipeline      # a primeira vez baixa 1,2 GB
python -m pytest -q
```

Fonte: [Dados Abertos da ONS](https://dados.ons.org.br/).
