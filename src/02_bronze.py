# Databricks notebook source
import os
import re
import shutil
import tempfile
import zipfile

from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "eleicoes")
dbutils.widgets.text("ano", "2024")
dbutils.widgets.text("arquivo", "votacao_candidato_munzona")

CATALOGO = dbutils.widgets.get("catalogo")
ANO      = int(dbutils.widgets.get("ano"))
ARQUIVO  = dbutils.widgets.get("arquivo").strip().lower()
if not re.fullmatch(r"[a-z_]+", ARQUIVO):
    raise ValueError(f"arquivo inválido: {ARQUIVO!r}")

LANDING = f"/Volumes/{CATALOGO}/bronze/landing/tse/ano={ANO}"
CSV     = f"/Volumes/{CATALOGO}/bronze/landing/tse_csv/{ARQUIVO}"
CKPT    = f"/Volumes/{CATALOGO}/bronze/checkpoints/{ARQUIVO}"
TABELA  = f"{CATALOGO}.bronze.{ARQUIVO}"

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {CATALOGO}.bronze")
spark.sql(f"CREATE VOLUME  IF NOT EXISTS {CATALOGO}.bronze.landing")
spark.sql(f"CREATE VOLUME  IF NOT EXISTS {CATALOGO}.bronze.checkpoints")

print(f"{LANDING}/*/{ARQUIVO}_{ANO}*.zip  ->  {TABELA}")

# COMMAND ----------

NOME_ZIP = re.compile(rf"^{ARQUIVO}_{ANO}(?:_[A-Z]{{2}})?\.zip$")


def zips_da_fatia():
    encontrados = sorted(
        os.path.join(raiz, nome)
        for raiz, _, nomes in os.walk(LANDING)
        for nome in nomes
        if NOME_ZIP.match(nome)
    )
    if not encontrados:
        raise FileNotFoundError(f"nenhum {ARQUIVO}_{ANO}*.zip em {LANDING}")
    return encontrados


def csvs_escolhidos(z):
    csvs   = [i for i in z.infolist() if i.filename.lower().endswith(".csv")]
    brasil = [i for i in csvs if i.filename.upper().endswith("_BRASIL.CSV")]
    return brasil or csvs


def descompactar(caminho_zip):
    pasta = f"{CSV}/ano={ANO}"
    os.makedirs(pasta, exist_ok=True)

    novos = []
    with zipfile.ZipFile(caminho_zip) as z:
        for membro in csvs_escolhidos(z):
            base    = os.path.splitext(os.path.basename(membro.filename))[0]
            destino = f"{pasta}/{base}__crc{membro.CRC:08x}.csv"
            if os.path.exists(destino):
                continue

            with tempfile.NamedTemporaryFile(delete=False) as tmp, z.open(membro) as origem:
                shutil.copyfileobj(origem, tmp, 8 * 1024 * 1024)
            try:
                shutil.copyfile(tmp.name, destino)
            finally:
                os.remove(tmp.name)
            novos.append(os.path.basename(destino))
    return novos

# COMMAND ----------

for caminho in zips_da_fatia():
    novos = descompactar(caminho)
    print(f"{os.path.basename(caminho):<45} {len(novos)} csv novo(s) {novos}")

# COMMAND ----------

antes = spark.table(TABELA).count() if spark.catalog.tableExists(TABELA) else 0

(spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("sep", ";")
    .option("encoding", "ISO-8859-1")
    .option("quote", '"')
    .option("escape", '"')
    .option("multiLine", "true")
    .option("cloudFiles.schemaLocation", f"{CKPT}/_schema")
    .option("cloudFiles.partitionColumns", "ano")
    .load(f"{CSV}/")
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
 .writeStream
    .option("checkpointLocation", CKPT)
    .trigger(availableNow=True)
    .toTable(TABELA)
 .awaitTermination())

depois = spark.table(TABELA).count()
print(f"{TABELA}: {depois - antes:,} linhas novas · {depois:,} no total".replace(",", "."))

# COMMAND ----------

display(spark.table(TABELA)
        .groupBy("ano", "_source_file")
        .agg(F.count("*").alias("linhas"), F.max("_ingested_at").alias("ingerido_em"))
        .orderBy("ano", "ingerido_em"))

# COMMAND ----------

# Recomeçar do zero esta fatia: tabela, checkpoint e CSV descompactados, juntos.
# spark.sql(f"DROP TABLE IF EXISTS {TABELA}")
# dbutils.fs.rm(CKPT, recurse=True)
# dbutils.fs.rm(CSV, recurse=True)
