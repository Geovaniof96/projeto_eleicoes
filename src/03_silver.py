# Databricks notebook source
# MAGIC %md
# MAGIC # 03_silver · votacao_candidato
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Origem** | `bronze.votacao_candidato_munzona` (todas as cargas) |
# MAGIC | **Destino** | `silver.votacao_candidato` |
# MAGIC | **Grão** | 1 linha = votos de 1 candidato, em 1 zona eleitoral, de 1 município, em 1 turno de 1 eleição |
# MAGIC | **Chave** | `cd_eleicao, nr_turno, sg_ue, nr_zona, cd_cargo, sq_candidato, voto_em_transito` |
# MAGIC | **Versão** | `gerado_em` (data e hora em que o TSE gerou o arquivo). Uma linha só é atualizada se vier de um arquivo mais novo **e** com conteúdo diferente (`_hash`) |
# MAGIC
# MAGIC **Escopo.** Entram todas as eleições do arquivo: a ordinária (1º e 2º turno) e as suplementares, que o TSE
# MAGIC publica no mesmo arquivo do ano com datas posteriores. Em 2024: 716.603 linhas do 1º turno, 558 do 2º turno e
# MAGIC 145 de eleições suplementares, 717.306 no total. Nada sai por escopo; quem precisa só da ordinária filtra
# MAGIC `cd_tipo_eleicao = 2` (a Gold faz isso). Linhas que somem de uma versão nova do arquivo não são apagadas.
# MAGIC
# MAGIC **Data quality.** Regras escritas depois de olhar o arquivo de 2024 inteiro:
# MAGIC
# MAGIC | Regra | Violações em 2024 | Decisão |
# MAGIC |---|---|---|
# MAGIC | R1 · chave sem nulo e sem repetição dentro de um mesmo arquivo | 0 | **Job falha**: sem chave confiável, o MERGE corrompe a tabela |
# MAGIC | R2 · `0 ≤ qt_votos_nominais_validos ≤ qt_votos_nominais` | 0 | **sai da Silver**: conta de votos impossível |
# MAGIC | R3 · `dt_eleicao` entre 1º/jan do `ano_eleicao` e hoje | 0 | **fica com marca** `data_fora_do_intervalo` |
# MAGIC | R4 · voto anulado (`ds_destinacao_votos` começa com `Anulado`) com votos válidos > 0 | 0 | **fica com marca** `valido_em_voto_anulado` |
# MAGIC
# MAGIC Dado que parece errado e não é: 10.909 linhas têm menos votos válidos que nominais (são votos anulados ou de
# MAGIC legenda), e 145 linhas têm `dt_eleicao` em 2025 ou 2026 dentro do arquivo de 2024 (eleições suplementares).
# MAGIC Nenhuma regra pune esses casos.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "eleicoes")
CATALOGO = dbutils.widgets.get("catalogo")

ORIGEM  = f"{CATALOGO}.bronze.votacao_candidato_munzona"
DESTINO = f"{CATALOGO}.silver.votacao_candidato"
CHAVE   = ["cd_eleicao", "nr_turno", "sg_ue", "nr_zona", "cd_cargo", "sq_candidato", "voto_em_transito"]
NULOS   = ["#NULO", "#NULO#", "#NE", "#NE#", ""]

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DESTINO} (
  ano_eleicao               INT       NOT NULL COMMENT 'Ano da eleição',
  cd_eleicao                INT       NOT NULL COMMENT 'Código da eleição no TSE (a ordinária e cada suplementar têm código próprio)',
  ds_eleicao                STRING             COMMENT 'Descrição da eleição',
  cd_tipo_eleicao           INT                COMMENT 'Tipo da eleição: 2 = ordinária, 1 = extraordinária (suplementar)',
  nm_tipo_eleicao           STRING             COMMENT 'Nome do tipo da eleição',
  dt_eleicao                DATE               COMMENT 'Data do turno',
  nr_turno                  INT       NOT NULL COMMENT 'Turno: 1 ou 2',
  sg_uf                     STRING             COMMENT 'Sigla da UF',
  sg_ue                     STRING    NOT NULL COMMENT 'Código da unidade eleitoral (em eleição municipal, o município) com 5 dígitos',
  cd_municipio              INT                COMMENT 'Código TSE do município',
  nm_municipio              STRING             COMMENT 'Nome do município',
  nr_zona                   INT       NOT NULL COMMENT 'Número da zona eleitoral',
  cd_cargo                  INT       NOT NULL COMMENT 'Código do cargo: 11 = prefeito, 13 = vereador',
  ds_cargo                  STRING             COMMENT 'Nome do cargo',
  sq_candidato              BIGINT    NOT NULL COMMENT 'Identificador sequencial do candidato no TSE',
  nr_candidato              INT                COMMENT 'Número do candidato na urna',
  nm_candidato              STRING             COMMENT 'Nome civil do candidato',
  nm_urna_candidato         STRING             COMMENT 'Nome do candidato na urna',
  ds_situacao_julgamento    STRING             COMMENT 'Situação do julgamento do registro da candidatura',
  ds_situacao_cassacao      STRING             COMMENT 'Situação de cassação; nulo quando não se aplica',
  tp_agremiacao             STRING             COMMENT 'Partido isolado, coligação ou federação',
  nr_partido                INT                COMMENT 'Número do partido',
  sg_partido                STRING             COMMENT 'Sigla do partido',
  nm_partido                STRING             COMMENT 'Nome do partido',
  sg_federacao              STRING             COMMENT 'Sigla da federação; nulo quando o partido não está em federação',
  sq_coligacao              BIGINT             COMMENT 'Identificador da coligação no TSE',
  nm_coligacao              STRING             COMMENT 'Nome da coligação, sem espaços nas pontas',
  voto_em_transito          BOOLEAN   NOT NULL COMMENT 'Votos vindos de urna de trânsito',
  ds_destinacao_votos       STRING             COMMENT 'Destinação dos votos: Válido, Válido (legenda), Anulado, Anulado sub judice',
  qt_votos_nominais         BIGINT             COMMENT 'Votos nominais recebidos na zona',
  qt_votos_nominais_validos BIGINT             COMMENT 'Votos nominais válidos na zona (zero quando os votos foram anulados)',
  cd_sit_tot_turno          INT                COMMENT 'Código da situação do candidato ao fim do turno',
  ds_sit_tot_turno          STRING             COMMENT 'Situação ao fim do turno: ELEITO, ELEITO POR QP, ELEITO POR MÉDIA, SUPLENTE, NÃO ELEITO, 2º TURNO',
  dq_alertas                ARRAY<STRING>      COMMENT 'Regras de data quality violadas que não tiram a linha da Silver (R3, R4); vazio quando a linha passou em todas',
  gerado_em                 TIMESTAMP NOT NULL COMMENT 'Versão: data e hora em que o TSE gerou o arquivo de origem',
  _hash                     STRING    NOT NULL COMMENT 'SHA-256 das colunas de negócio; muda só quando o conteúdo da linha muda',
  _source_file              STRING             COMMENT 'CSV da landing que trouxe a versão atual da linha',
  _ingested_at              TIMESTAMP          COMMENT 'Quando a versão atual entrou na Bronze',
  _atualizado_em            TIMESTAMP          COMMENT 'Quando o MERGE gravou a versão atual na Silver'
)
COMMENT 'Votação nominal por candidato, zona e turno das eleições do TSE. Grão: candidato × zona × turno × eleição. Versão: gerado_em.'
""")

# COMMAND ----------

def texto(coluna):
    valor = F.trim(F.col(coluna))
    return F.when(valor.isin(NULOS), None).otherwise(valor)


def numero(coluna, tipo="int"):
    return F.expr(f"try_cast(nullif(trim({coluna}), '') AS {tipo})")


tipada = spark.table(ORIGEM).select(
    numero("ANO_ELEICAO").alias("ano_eleicao"),
    numero("CD_ELEICAO").alias("cd_eleicao"),
    texto("DS_ELEICAO").alias("ds_eleicao"),
    numero("CD_TIPO_ELEICAO").alias("cd_tipo_eleicao"),
    texto("NM_TIPO_ELEICAO").alias("nm_tipo_eleicao"),
    F.expr("try_to_timestamp(DT_ELEICAO, 'dd/MM/yyyy')").cast("date").alias("dt_eleicao"),
    numero("NR_TURNO").alias("nr_turno"),
    texto("SG_UF").alias("sg_uf"),
    texto("SG_UE").alias("sg_ue"),
    numero("CD_MUNICIPIO").alias("cd_municipio"),
    texto("NM_MUNICIPIO").alias("nm_municipio"),
    numero("NR_ZONA").alias("nr_zona"),
    numero("CD_CARGO").alias("cd_cargo"),
    texto("DS_CARGO").alias("ds_cargo"),
    numero("SQ_CANDIDATO", "bigint").alias("sq_candidato"),
    numero("NR_CANDIDATO").alias("nr_candidato"),
    texto("NM_CANDIDATO").alias("nm_candidato"),
    texto("NM_URNA_CANDIDATO").alias("nm_urna_candidato"),
    texto("DS_SITUACAO_JULGAMENTO").alias("ds_situacao_julgamento"),
    texto("DS_SITUACAO_CASSACAO").alias("ds_situacao_cassacao"),
    texto("TP_AGREMIACAO").alias("tp_agremiacao"),
    numero("NR_PARTIDO").alias("nr_partido"),
    texto("SG_PARTIDO").alias("sg_partido"),
    texto("NM_PARTIDO").alias("nm_partido"),
    texto("SG_FEDERACAO").alias("sg_federacao"),
    numero("SQ_COLIGACAO", "bigint").alias("sq_coligacao"),
    texto("NM_COLIGACAO").alias("nm_coligacao"),
    F.coalesce(texto("ST_VOTO_EM_TRANSITO") == "S", F.lit(False)).alias("voto_em_transito"),
    texto("NM_TIPO_DESTINACAO_VOTOS").alias("ds_destinacao_votos"),
    numero("QT_VOTOS_NOMINAIS", "bigint").alias("qt_votos_nominais"),
    numero("QT_VOTOS_NOMINAIS_VALIDOS", "bigint").alias("qt_votos_nominais_validos"),
    numero("CD_SIT_TOT_TURNO").alias("cd_sit_tot_turno"),
    texto("DS_SIT_TOT_TURNO").alias("ds_sit_tot_turno"),
    F.expr("try_to_timestamp(concat(DT_GERACAO, ' ', HH_GERACAO), 'dd/MM/yyyy HH:mm:ss')").alias("gerado_em"),
    F.col("_source_file"),
    F.col("_ingested_at"),
)

NEGOCIO = [c for c in tipada.columns if c not in ("gerado_em", "_source_file", "_ingested_at")]
tipada  = tipada.withColumn("_hash", F.sha2(F.to_json(F.struct(*NEGOCIO)), 256))

# COMMAND ----------

print("Escopo: linhas por eleição e turno (todas as cargas da Bronze)")
display(tipada.groupBy("ano_eleicao", "cd_tipo_eleicao", "nm_tipo_eleicao", "nr_turno")
              .agg(F.count("*").alias("linhas"), F.countDistinct("cd_eleicao").alias("eleicoes"))
              .orderBy("ano_eleicao", "cd_tipo_eleicao", "nr_turno"))

# COMMAND ----------

chave_nula = tipada.where(" OR ".join(f"{c} IS NULL" for c in CHAVE + ["ano_eleicao", "gerado_em"]))
chave_repetida = (tipada.groupBy(*CHAVE, "_source_file").count().where("count > 1"))

r2 = ~F.col("qt_votos_nominais_validos").between(F.lit(0), F.col("qt_votos_nominais"))
r3 = ~F.col("dt_eleicao").between(F.make_date(F.col("ano_eleicao"), F.lit(1), F.lit(1)), F.current_date())
r4 = F.col("ds_destinacao_votos").startswith("Anulado") & (F.col("qt_votos_nominais_validos") > 0)

regras = [
    ("R1 chave nula",                     chave_nula.count(),                     "Job falha"),
    ("R1 chave repetida no mesmo arquivo", chave_repetida.count(),                "Job falha"),
    ("R2 votos fora de [0, nominais]",     tipada.where(F.coalesce(r2, F.lit(True))).count(), "sai da Silver"),
    ("R3 data fora do intervalo",          tipada.where(F.coalesce(r3, F.lit(True))).count(), "marca data_fora_do_intervalo"),
    ("R4 válido em voto anulado",          tipada.where(F.coalesce(r4, F.lit(False))).count(), "marca valido_em_voto_anulado"),
]
display(spark.createDataFrame(regras, "regra string, linhas_violando long, decisao string"))

if regras[0][1] or regras[1][1]:
    raise ValueError(f"R1 violada: {regras[0][1]} linha(s) sem chave, {regras[1][1]} chave(s) repetida(s)")

# COMMAND ----------

mais_nova = Window.partitionBy(*CHAVE).orderBy(F.col("gerado_em").desc(), F.col("_ingested_at").desc())

origem = (tipada
    .where(~F.coalesce(r2, F.lit(True)))
    .withColumn("dq_alertas", F.filter(F.array(
        F.when(F.coalesce(r3, F.lit(True)), F.lit("data_fora_do_intervalo")),
        F.when(F.coalesce(r4, F.lit(False)), F.lit("valido_em_voto_anulado")),
    ), lambda x: x.isNotNull()))
    .withColumn("_versao", F.row_number().over(mais_nova))
    .where("_versao = 1")
    .drop("_versao")
    .withColumn("_atualizado_em", F.current_timestamp()))

origem.createOrReplaceTempView("origem_silver")

MERGE = f"""
MERGE INTO {DESTINO} t
USING origem_silver s
ON  {" AND ".join(f"t.{c} = s.{c}" for c in CHAVE)}
WHEN MATCHED AND s.gerado_em > t.gerado_em AND s._hash <> t._hash THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""

def merge():
    r = spark.sql(MERGE).first()
    return r["num_inserted_rows"], r["num_updated_rows"]

inseridas, atualizadas = merge()
print(f"1º MERGE: {inseridas:,} inseridas · {atualizadas:,} atualizadas".replace(",", "."))

inseridas, atualizadas = merge()
print(f"2º MERGE: {inseridas:,} inseridas · {atualizadas:,} atualizadas".replace(",", "."))
if inseridas or atualizadas:
    raise ValueError("o 2º MERGE deveria mexer em 0 linhas")

# COMMAND ----------

r = spark.table(DESTINO).agg(
        F.count("*").alias("linhas"),
        F.sum("qt_votos_nominais_validos").alias("votos_validos"),
        F.sum(F.when(F.size("dq_alertas") > 0, 1).otherwise(0)).alias("com_alerta"),
    ).first()
print(f"{DESTINO}: {r.linhas:,} linhas · {r.votos_validos:,} votos nominais válidos · {r.com_alerta:,} com alerta".replace(",", "."))
