# Databricks notebook source
import os
import re
import shutil
import tempfile
import time
import zipfile
from urllib.parse import urlparse

import requests

dbutils.widgets.text("catalogo", "eleicoes")
dbutils.widgets.text("ano", "2024")
dbutils.widgets.text("conjuntos", "candidatos,resultados")
dbutils.widgets.dropdown("por_uf", "nao", ["nao", "sim"])

CATALOGO  = dbutils.widgets.get("catalogo")
ANO       = int(dbutils.widgets.get("ano"))
CONJUNTOS = [c.strip() for c in dbutils.widgets.get("conjuntos").split(",") if c.strip()]
POR_UF    = dbutils.widgets.get("por_uf") == "sim"

API     = "https://dadosabertos.tse.jus.br/api/3/action"
LANDING = f"/Volumes/{CATALOGO}/bronze/landing/tse"
HEADERS = {"Accept-Encoding": "identity"}

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {CATALOGO}.bronze")
spark.sql(f"CREATE VOLUME  IF NOT EXISTS {CATALOGO}.bronze.landing")

# COMMAND ----------

def chamar(url, params=None, metodo="GET", stream=False, tentativas=5):
    ultimo = None
    for i in range(tentativas):
        try:
            r = requests.request(metodo, url, params=params, headers=HEADERS, stream=stream, timeout=120)
        except (requests.ConnectionError, requests.Timeout) as erro:
            ultimo = erro
            print(f"  {type(erro).__name__} em {url}, nova tentativa em {2 ** i}s")
            time.sleep(2 ** i)
            continue
        if r.status_code == 429 or r.status_code >= 500:
            ultimo = requests.HTTPError(f"{r.status_code} em {url}", response=r)
            print(f"  {r.status_code} em {url}, nova tentativa em {2 ** i}s")
            r.close()
            time.sleep(2 ** i)
            continue
        r.raise_for_status()
        return r
    raise ultimo


def listar_arquivos(conjunto, ano):
    pacote = chamar(f"{API}/package_show", {"id": f"{conjunto}-{ano}"}).json()
    if not pacote.get("success"):
        raise ValueError(f"pacote {conjunto}-{ano}: {pacote.get('error')}")

    arquivos = {}
    for rec in pacote["result"]["resources"]:
        if (rec.get("format") or "").upper() != "CSV":
            continue
        if not POR_UF and re.match(r"^[A-Z]{2} - ", rec["name"]):
            continue
        arquivos[rec["url"]] = rec["name"]
    return arquivos


def extrair_arquivo(ano, conjunto, url):
    nome    = os.path.basename(urlparse(url).path)
    destino = f"{LANDING}/ano={ano}/conjunto={conjunto}/{nome}"

    esperado = int(chamar(url, metodo="HEAD").headers["Content-Length"])

    with tempfile.NamedTemporaryFile(suffix=".zip", delete=False) as tmp:
        with chamar(url, stream=True) as r:
            for bloco in r.iter_content(chunk_size=8 * 1024 * 1024):
                tmp.write(bloco)
        recebidos = tmp.tell()

    try:
        if recebidos != esperado:
            raise ValueError(f"HEAD disse {esperado} bytes, vieram {recebidos}")

        with zipfile.ZipFile(tmp.name) as z:
            corrompido = z.testzip()
            if corrompido:
                raise ValueError(f"{corrompido} corrompido dentro do zip")
            csvs = sum(n.lower().endswith(".csv") for n in z.namelist())
        if csvs == 0:
            raise ValueError("zip sem nenhum CSV")

        os.makedirs(os.path.dirname(destino), exist_ok=True)
        shutil.copyfile(tmp.name, destino)
    finally:
        os.remove(tmp.name)

    return esperado, recebidos, csvs

# COMMAND ----------

falhas, total_bytes, total_arquivos = [], 0, 0
for conjunto in CONJUNTOS:
    try:
        arquivos = listar_arquivos(conjunto, ANO)
    except Exception as erro:
        falhas.append((f"{conjunto}-{ANO}", str(erro)))
        print(f"✗ {conjunto:<12}{erro}")
        continue

    for url in arquivos:
        nome = os.path.basename(urlparse(url).path)
        try:
            esperado, recebidos, csvs = extrair_arquivo(ANO, conjunto, url)
            total_bytes    += recebidos
            total_arquivos += 1
            print(f"✓ {conjunto:<12}{nome:<46}{recebidos / 1e6:>8.1f} MB")
        except Exception as erro:
            falhas.append((f"{conjunto}/{nome}", str(erro)))
            print(f"✗ {conjunto:<12}{nome:<46}{erro}")
        time.sleep(1)

print(f"total: {total_arquivos} arquivos, {total_bytes / 1e6:.1f} MB")
if falhas:
    raise Exception(f"{len(falhas)} arquivo(s) falharam: {falhas}")

# COMMAND ----------

n, tamanho = 0, 0
for pasta in dbutils.fs.ls(f"{LANDING}/ano={ANO}/"):
    for a in dbutils.fs.ls(pasta.path):
        n, tamanho = n + 1, tamanho + a.size
        print(f"{pasta.name:<22} {a.name:<46} {a.size / 1e6:>7.1f} MB")
print(f"{n} arquivos, {tamanho / 1e6:.1f} MB")
