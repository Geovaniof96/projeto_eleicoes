# Databricks notebook source
# MAGIC %md
# MAGIC # 04_gold
# MAGIC
# MAGIC | Tabela | Pergunta | Grão |
# MAGIC |---|---|---|
# MAGIC | `gold.resultado_candidato` | Quantos votos válidos cada candidato teve em cada disputa, em que posição ficou e se foi eleito? | candidato × disputa (eleição, turno, município, cargo) |
# MAGIC | `gold.eleitos_partido` | Quantos prefeitos e vereadores cada partido elegeu na eleição ordinária, e com quantos votos no 1º turno? | ano × cargo × partido |
# MAGIC
# MAGIC Conferências contra a Silver: a soma de votos válidos de cada tabela tem que bater com a da Silver no mesmo
# MAGIC recorte, e o total de eleitos tem que bater com os candidatos distintos marcados como eleitos na Silver.

# COMMAND ----------

dbutils.widgets.text("catalogo", "eleicoes")
CATALOGO = dbutils.widgets.get("catalogo")

SILVER    = f"{CATALOGO}.silver.votacao_candidato"
RESULTADO = f"{CATALOGO}.gold.resultado_candidato"
PARTIDO   = f"{CATALOGO}.gold.eleitos_partido"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.gold")


def comentar(tabela, comentarios):
    for coluna, texto in comentarios.items():
        texto = texto.replace("'", "\\'")
        spark.sql(f"ALTER TABLE {tabela} ALTER COLUMN {coluna} COMMENT '{texto}'")


def conferir(nome, gold, silver):
    print(f"{nome:<45} gold={gold:>14,}  silver={silver:>14,}".replace(",", "."))
    if gold != silver:
        raise ValueError(f"{nome}: gold={gold}, silver={silver}")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {RESULTADO}
COMMENT 'Pergunta: quantos votos válidos cada candidato teve em cada disputa, em que posição ficou e se foi eleito? Grão: candidato × disputa (cd_eleicao, nr_turno, sg_ue, cd_cargo).'
AS
WITH por_candidato AS (
  SELECT ano_eleicao, cd_eleicao, ds_eleicao, cd_tipo_eleicao, dt_eleicao, nr_turno,
         sg_uf, sg_ue, nm_municipio, cd_cargo, ds_cargo,
         sq_candidato, nr_candidato, nm_urna_candidato, sg_partido, sg_federacao, nm_coligacao,
         ds_sit_tot_turno,
         count(DISTINCT nr_zona)        AS qt_zonas,
         sum(qt_votos_nominais)         AS qt_votos_nominais,
         sum(qt_votos_nominais_validos) AS qt_votos_validos
  FROM {SILVER}
  GROUP BY ALL
)
SELECT *,
       sum(qt_votos_validos) OVER (PARTITION BY cd_eleicao, nr_turno, sg_ue, cd_cargo) AS qt_votos_validos_disputa,
       round(100 * qt_votos_validos
             / nullif(sum(qt_votos_validos) OVER (PARTITION BY cd_eleicao, nr_turno, sg_ue, cd_cargo), 0), 2) AS pc_votos_validos,
       row_number() OVER (PARTITION BY cd_eleicao, nr_turno, sg_ue, cd_cargo
                          ORDER BY qt_votos_validos DESC, nr_candidato)                      AS nr_posicao,
       coalesce(ds_sit_tot_turno LIKE 'ELEITO%', false)                                      AS eleito
FROM por_candidato
""")

comentar(RESULTADO, {
    "ano_eleicao": "Ano da eleição",
    "cd_eleicao": "Código da eleição no TSE",
    "ds_eleicao": "Descrição da eleição",
    "cd_tipo_eleicao": "2 = ordinária, 1 = suplementar",
    "dt_eleicao": "Data do turno",
    "nr_turno": "Turno",
    "sg_uf": "Sigla da UF",
    "sg_ue": "Código da unidade eleitoral (município)",
    "nm_municipio": "Nome do município",
    "cd_cargo": "11 = prefeito, 13 = vereador",
    "ds_cargo": "Nome do cargo",
    "sq_candidato": "Identificador do candidato no TSE",
    "nr_candidato": "Número na urna",
    "nm_urna_candidato": "Nome na urna",
    "sg_partido": "Sigla do partido",
    "sg_federacao": "Sigla da federação, quando houver",
    "nm_coligacao": "Nome da coligação",
    "ds_sit_tot_turno": "Situação do candidato ao fim do turno",
    "qt_zonas": "Zonas eleitorais em que o candidato aparece",
    "qt_votos_nominais": "Votos nominais somados em todas as zonas",
    "qt_votos_validos": "Votos nominais válidos somados em todas as zonas",
    "qt_votos_validos_disputa": "Total de votos válidos de todos os candidatos da mesma disputa",
    "pc_votos_validos": "Percentual dos votos válidos da disputa",
    "nr_posicao": "Posição na disputa por votos válidos (desempate pelo número na urna)",
    "eleito": "Verdadeiro quando a situação começa com ELEITO",
})

r = spark.sql(f"SELECT count(*) AS linhas, count(DISTINCT cd_eleicao, nr_turno, sg_ue, cd_cargo, sq_candidato) AS chaves FROM {RESULTADO}").first()
if r.linhas != r.chaves:
    raise ValueError(f"{RESULTADO}: {r.linhas} linhas para {r.chaves} chaves, grão quebrado")

conferir("resultado_candidato · votos válidos",
         spark.sql(f"SELECT sum(qt_votos_validos) FROM {RESULTADO}").first()[0],
         spark.sql(f"SELECT sum(qt_votos_nominais_validos) FROM {SILVER}").first()[0])

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {PARTIDO}
COMMENT 'Pergunta: quantos prefeitos e vereadores cada partido elegeu na eleição ordinária, e com quantos votos válidos no 1º turno? Grão: ano × cargo × partido. Suplementares ficam de fora.'
AS
WITH ordinaria AS (
  SELECT * FROM {SILVER} WHERE cd_tipo_eleicao = 2
),
votos AS (
  SELECT ano_eleicao, cd_cargo, ds_cargo, sg_partido,
         count(DISTINCT sq_candidato)   AS qt_candidatos,
         sum(qt_votos_nominais_validos) AS qt_votos_validos_1t
  FROM ordinaria
  WHERE nr_turno = 1
  GROUP BY ALL
),
eleitos AS (
  SELECT ano_eleicao, cd_cargo, sg_partido, count(DISTINCT sq_candidato) AS qt_eleitos
  FROM ordinaria
  WHERE ds_sit_tot_turno LIKE 'ELEITO%'
  GROUP BY ALL
)
SELECT v.ano_eleicao, v.cd_cargo, v.ds_cargo, v.sg_partido,
       v.qt_candidatos,
       coalesce(e.qt_eleitos, 0) AS qt_eleitos,
       v.qt_votos_validos_1t,
       round(100 * v.qt_votos_validos_1t
             / sum(v.qt_votos_validos_1t) OVER (PARTITION BY v.ano_eleicao, v.cd_cargo), 2) AS pc_votos_validos_1t,
       round(100 * coalesce(e.qt_eleitos, 0)
             / nullif(sum(coalesce(e.qt_eleitos, 0)) OVER (PARTITION BY v.ano_eleicao, v.cd_cargo), 0), 2) AS pc_eleitos
FROM votos v
LEFT JOIN eleitos e USING (ano_eleicao, cd_cargo, sg_partido)
""")

comentar(PARTIDO, {
    "ano_eleicao": "Ano da eleição",
    "cd_cargo": "11 = prefeito, 13 = vereador",
    "ds_cargo": "Nome do cargo",
    "sg_partido": "Sigla do partido",
    "qt_candidatos": "Candidatos do partido no 1º turno",
    "qt_eleitos": "Candidatos eleitos (1º ou 2º turno)",
    "qt_votos_validos_1t": "Votos nominais válidos no 1º turno",
    "pc_votos_validos_1t": "Percentual dos votos válidos do cargo no 1º turno",
    "pc_eleitos": "Percentual dos eleitos do cargo",
})

conferir("eleitos_partido · votos válidos 1º turno",
         spark.sql(f"SELECT sum(qt_votos_validos_1t) FROM {PARTIDO}").first()[0],
         spark.sql(f"SELECT sum(qt_votos_nominais_validos) FROM {SILVER} WHERE cd_tipo_eleicao = 2 AND nr_turno = 1").first()[0])

conferir("eleitos_partido · eleitos",
         spark.sql(f"SELECT sum(qt_eleitos) FROM {PARTIDO}").first()[0],
         spark.sql(f"""SELECT count(DISTINCT cd_cargo, sq_candidato) FROM {SILVER}
                       WHERE cd_tipo_eleicao = 2 AND ds_sit_tot_turno LIKE 'ELEITO%'""").first()[0])

# COMMAND ----------

display(spark.sql(f"""
SELECT ds_cargo, sg_partido, qt_eleitos, pc_eleitos, qt_votos_validos_1t
FROM {PARTIDO}
ORDER BY cd_cargo, qt_eleitos DESC
"""))
