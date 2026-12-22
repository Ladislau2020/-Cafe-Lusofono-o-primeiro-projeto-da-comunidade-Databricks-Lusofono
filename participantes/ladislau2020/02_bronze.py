# Databricks notebook source
# MAGIC %md
# MAGIC # Pedidos com Auto Loader (notebook Python 02_bronze)

# COMMAND ----------

from pyspark.sql import functions as F

BASE = "/Volumes/lusofono/cafe_raw/landing"
CHECKPOINT = f"{BASE}/_checkpoints/bronze_pedidos"

consulta = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", CHECKPOINT)          # onde o Auto Loader guarda o esquema inferido
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaHints", "data_hora STRING, total_local DOUBLE")
    .load(f"{BASE}/pedidos/")
    .withColumn("_ficheiro", F.col("_metadata.file_path"))     # linhagem: de que ficheiro veio a linha
    .withColumn("_ingestao_ts", F.current_timestamp())
    .writeStream
    .option("checkpointLocation", CHECKPOINT)                  # lembra-se dos ficheiros já lidos
    .option("mergeSchema", "true")
    .trigger(availableNow=True)                                # lê o que há de novo e para (o modo suportado em Serverless)
    .toTable("lusofono.cafe_bronze.pedidos")
)
consulta.awaitTermination()
print(spark.table("lusofono.cafe_bronze.pedidos").count(), "linhas na Bronze")

# COMMAND ----------

