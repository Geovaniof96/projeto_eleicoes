# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS eleicoes;
# MAGIC CREATE SCHEMA  IF NOT EXISTS eleicoes.bronze;
# MAGIC CREATE VOLUME  IF NOT EXISTS eleicoes.bronze.landing;
# MAGIC CREATE VOLUME  IF NOT EXISTS eleicoes.bronze.checkpoints;

# COMMAND ----------

import os
import re
import shutil
import tempfile
import zipfile

from pyspark.sql import functions as F

LANDING = "/Volumes/eleicoes/bronze/landing/tse"
CSV     = "/Volumes/eleicoes/bronze/landing/tse_csv"
CKPT    = "/Volumes/eleicoes/bronze/checkpoints"
SCHEMA  = "eleicoes.bronze"

NOME_ZIP = re.compile(r"^(?P<tabela>.+?)_(?P<ano>\d{4})(?:_[A-Z]{2})?\.zip$")

# COMMAND ----------

def csvs_escolhidos(z):
    csvs   = [n for n in z.namelist() if n.lower().endswith(".csv")]
    brasil = [n for n in csvs if n.upper().endswith("_BRASIL.CSV")]
    return brasil or csvs


def descompactar(caminho_zip):
    m = NOME_ZIP.match(os.path.basename(caminho_zip))
    if not m:
        raise ValueError(f"nome de arquivo inesperado: {caminho_zip}")
    tabela, ano = m["tabela"].lower(), m["ano"]

    pasta = f"{CSV}/{tabela}/ano={ano}"
    os.makedirs(pasta, exist_ok=True)

    gerados = 0
    with zipfile.ZipFile(caminho_zip) as z:
        for membro in csvs_escolhidos(z):
            destino = f"{pasta}/{os.path.basename(membro)}"
            if os.path.exists(destino) and os.path.getmtime(destino) >= os.path.getmtime(caminho_zip):
                continue

            with tempfile.NamedTemporaryFile(delete=False) as tmp, z.open(membro) as origem:
                shutil.copyfileobj(origem, tmp, 8 * 1024 * 1024)
            try:
                shutil.copyfile(tmp.name, destino)
            finally:
                os.remove(tmp.name)
            gerados += 1

    return tabela, gerados

# COMMAND ----------

falhas = []
for raiz, _, arquivos in os.walk(LANDING):
    for nome in sorted(arquivos):
        if not nome.endswith(".zip"):
            continue
        try:
            tabela, gerados = descompactar(os.path.join(raiz, nome))
            print(f"✓ {nome:<50} -> {tabela:<30} {gerados} csv novo(s)")
        except Exception as erro:
            falhas.append((nome, str(erro)))
            print(f"✗ {nome:<50} {erro}")

if falhas:
    raise Exception(f"{len(falhas)} zip(s) falharam: {falhas}")

# COMMAND ----------

def ingerir(tabela):
    nome = f"{SCHEMA}.{tabela}"
    ckpt = f"{CKPT}/{tabela}"
    antes = spark.table(nome).count() if spark.catalog.tableExists(nome) else 0

    (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("sep", ";")
        .option("encoding", "ISO-8859-1")
        .option("quote", '"')
        .option("escape", '"')
        .option("multiLine", "true")
        .option("cloudFiles.schemaLocation", f"{ckpt}/_schema")
        .option("cloudFiles.partitionColumns", "ano")
        .load(f"{CSV}/{tabela}/")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
     .writeStream
        .option("checkpointLocation", ckpt)
        .trigger(availableNow=True)
        .toTable(nome)
     .awaitTermination())

    return antes, spark.table(nome).count()

# COMMAND ----------

falhas = []
print(f"{'tabela':<40}{'novas':>12}{'total':>14}")
for tabela in sorted(os.listdir(CSV)):
    try:
        antes, depois = ingerir(tabela)
        print(f"✓ {SCHEMA}.{tabela:<30}{depois - antes:>12,}{depois:>14,}".replace(",", "."))
    except Exception as erro:
        falhas.append((tabela, str(erro)))
        print(f"✗ {SCHEMA}.{tabela:<30}{erro}")

if falhas:
    raise Exception(f"{len(falhas)} tabela(s) falharam: {falhas}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN eleicoes.bronze

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ano, _source_file, count(*) AS linhas
# MAGIC FROM eleicoes.bronze.consulta_cand
# MAGIC GROUP BY ALL
# MAGIC ORDER BY ano

# COMMAND ----------

# Recomeçar do zero: apaga tabelas, checkpoints e CSV descompactados, juntos.
# for tabela in os.listdir(CSV):
#     spark.sql(f"DROP TABLE IF EXISTS {SCHEMA}.{tabela}")
#     dbutils.fs.rm(f"{CKPT}/{tabela}", recurse=True)
# dbutils.fs.rm(CSV, recurse=True)
