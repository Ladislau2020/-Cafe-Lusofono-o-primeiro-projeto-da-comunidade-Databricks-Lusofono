# Databricks notebook source
# MAGIC %md
# MAGIC # 03_Spark_Missão 3 Silver: limpar e enriquecer

# COMMAND ----------

from pyspark.sql import functions as F, Window

b = spark.table("lusofono.cafe_bronze.pedidos")
lojas = spark.table("lusofono.cafe_bronze.lojas").select("loja_id", F.col("nome").alias("loja"), "cidade", "pais")
taxas = spark.table("lusofono.cafe_bronze.taxas_cambio")

b = b.withColumn("data_hora_ts", F.coalesce(
        F.try_to_timestamp("data_hora", F.lit("yyyy-MM-dd HH:mm:ss")),
        F.try_to_timestamp("data_hora", F.lit("yyyy-MM-dd'T'HH:mm:ss")),
        F.try_to_timestamp("data_hora", F.lit("dd/MM/yyyy HH:mm"))))

valido = (F.col("pedido_id").isNotNull() & F.col("loja_id").isNotNull()
          & (F.col("total_local") > 0) & F.col("data_hora_ts").isNotNull())

w = Window.partitionBy("pedido_id").orderBy("_ingestao_ts")
silver = (b.filter(valido)
           .withColumn("n", F.row_number().over(w)).filter("n = 1").drop("n")
           .join(lojas, "loja_id").join(taxas, "moeda")
           .withColumn("total_eur", F.round(F.col("total_local") * F.col("taxa_para_eur"), 2).cast("decimal(12,2)"))
           .withColumn("gorjeta_eur", F.round(F.coalesce("gorjeta_local", F.lit(0)) * F.col("taxa_para_eur"), 2).cast("decimal(12,2)"))
           .withColumn("data", F.to_date("data_hora_ts"))
           .select("pedido_id", "loja_id", "loja", "cidade", "pais", F.col("data_hora_ts").alias("data_hora"), "data",
                   "canal", "moeda", "total_local", "total_eur", "gorjeta_eur", "itens"))
silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("lusofono.cafe_silver.pedidos")