# projeto_eleicoes

Lakehouse com os resultados das eleições brasileiras, a partir dos dados abertos do Tribunal Superior Eleitoral (TSE),
em Databricks com Unity Catalog e Declarative Automation Bundles.

## A pergunta

**Quais partidos elegeram mais prefeitos e vereadores, e com quantos votos?** E, descendo um nível: quantos votos
cada candidato teve em cada município, em que posição ficou e se foi eleito.

## A API

[Portal de Dados Abertos do TSE](https://dadosabertos.tse.jus.br), uma instância CKAN.

| Chamada | Para quê |
|---|---|
| `GET /api/3/action/package_show?id=<conjunto>-<ano>` | catálogo de um conjunto (`resultados-2024`, `candidatos-2024`…): lista os recursos, cada um com a URL de um `.zip` no CDN |
| `HEAD https://cdn.tse.jus.br/...zip` | tamanho do arquivo em bytes (`Content-Length`), antes de baixar |
| `GET https://cdn.tse.jus.br/...zip` | o arquivo: um CSV por UF, um `_BRASIL.csv` com tudo e um `leiame.pdf` |

Os CSV vêm em latin-1, separados por `;`, com textos entre aspas. Vazios aparecem como `#NULO` ou `#NE`.
Ano sem eleição (ímpar) responde **404**.

## Camadas

```
API CKAN + CDN do TSE
      │  01_extract     HEAD + GET, confere bytes e integridade do zip
      ▼
landing  /Volumes/<catalogo>/bronze/landing/tse/ano=<ano>/conjunto=<conjunto>/<arquivo>.zip
      │  02_bronze      descompacta o _BRASIL.csv e lê com Auto Loader (uma execução por arquivo)
      ▼
bronze   <catalogo>.bronze.<arquivo>                 texto como veio + ano, _ingested_at, _source_file
      │  03_silver      tipos, contrato, data quality, MERGE por chave e versão
      ▼
silver   <catalogo>.silver.votacao_candidato
      │  04_gold        CREATE OR REPLACE + conferência contra a Silver
      ▼
gold     <catalogo>.gold.resultado_candidato
         <catalogo>.gold.eleitos_partido
```

| Pasta | Conteúdo |
|---|---|
| `databricks.yml` | bundle, variáveis (`catalogo`, `ano`, `conjuntos`, `arquivos_bronze`) e ambientes `dev` / `prod` |
| `resources/eleicoes_pipeline.job.yml` | Job `extract → bronze (for each arquivo) → silver → gold` |
| `src/` | os quatro notebooks |

## Decisões

**Landing.** O `.zip` é gravado byte a byte, sem descompactar, em caminho determinístico: rodar de novo sobrescreve
o mesmo arquivo. Só chega à landing depois de conferido: bytes recebidos = `Content-Length` do `HEAD`, e o zip
abre sem erro de CRC.

**Bronze.** Um notebook só, parametrizado por `ano` e `arquivo` (a fatia). A pasta da landing, a pasta dos CSV, o
checkpoint e a tabela saem desses dois parâmetros. Só o `_BRASIL.csv` é lido, porque os CSV por UF repetem as mesmas
linhas. O CSV descompactado leva no nome o CRC do conteúdo (`..._BRASIL__crc1a2b3c4d.csv`): conteúdo igual mantém
o mesmo nome e o Auto Loader não relê; conteúdo novo gera um nome novo e entra como uma nova carga. Todas as
colunas ficam como texto.

**Silver: grão.** 1 linha = votos de 1 candidato, em 1 zona eleitoral, de 1 município, em 1 turno de 1 eleição.

**Silver: chave.** `cd_eleicao, nr_turno, sg_ue, nr_zona, cd_cargo, sq_candidato, voto_em_transito`. A eleição entra
na chave porque o arquivo de 2024 traz também as eleições suplementares, com código próprio. Conferido no arquivo
de 2024: 717.306 linhas, 717.306 chaves.

**Silver: versão.** `gerado_em`, a data e hora em que o TSE gerou o arquivo (`DT_GERACAO` + `HH_GERACAO`). O MERGE
atualiza uma linha só se a nova versão for mais recente **e** o conteúdo mudar (`_hash` das colunas de negócio).
Por isso o segundo MERGE da mesma execução mexe em 0 linhas, e o notebook falha se não mexer.

**Silver: escopo.** Entram a eleição ordinária (1º e 2º turno) e as suplementares. Em 2024: 716.603 linhas do
1º turno, 558 do 2º turno e 145 de suplementares. Nada sai por escopo. Linhas que somem de uma versão nova do
arquivo não são apagadas.

**Silver: data quality.**

| Regra | Violações em 2024 | Decisão |
|---|---|---|
| R1 chave sem nulo e sem repetição no mesmo arquivo | 0 | Job falha |
| R2 `0 ≤ votos válidos ≤ votos nominais` | 0 | sai da Silver |
| R3 `dt_eleicao` entre 1º/jan do ano e hoje | 0 | marca `data_fora_do_intervalo` |
| R4 voto anulado com votos válidos > 0 | 0 | marca `valido_em_voto_anulado` |

Parece erro, mas é dado bom: 10.909 linhas com menos válidos que nominais (votos anulados) e 145 com data em
2025 ou 2026 dentro do arquivo de 2024 (suplementares).

**Gold.**

| Tabela | Pergunta | Conferência contra a Silver |
|---|---|---|
| `resultado_candidato` | votos, percentual, posição e resultado de cada candidato em cada disputa | soma de votos válidos; grão sem repetição |
| `eleitos_partido` | prefeitos e vereadores eleitos por partido na eleição ordinária, e votos no 1º turno | soma de votos válidos do 1º turno; total de eleitos |

Números de 2024 para conferir: 5.528 prefeitos e 58.162 vereadores eleitos; 241.450.255 votos nominais válidos.

## Como rodar

```bash
databricks auth login --host https://<workspace>.cloud.databricks.com
databricks bundle validate
databricks bundle deploy                     # alvo dev: catálogo eleicoes_dev
databricks bundle run eleicoes_pipeline
databricks bundle deploy -t prod             # catálogo eleicoes
```

Testado com as eleições municipais de 2024. Para eleições gerais (2022, 2026) os cargos e os comentários da Gold
precisam ser revistos.
