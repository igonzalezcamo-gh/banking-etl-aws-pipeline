import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, when, abs as spark_abs, round as spark_round

# --- Inicialización del job ---
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# --- Leer desde el Data Catalog ---
dyf = glueContext.create_dynamic_frame.from_catalog(
    database="banking_etl_db",
    table_name="raw_paysim"
)
df = dyf.toDF()

# --- Reglas de calidad de datos ---
df = df.filter(col("amount") > 0)
df = df.dropDuplicates()

# Redondear campos monetarios a 2 decimales (estándar contable: centavos)
df = df.withColumn("amount", spark_round(col("amount"), 2)) \
       .withColumn("oldbalanceorg", spark_round(col("oldbalanceorg"), 2)) \
       .withColumn("newbalanceorig", spark_round(col("newbalanceorig"), 2)) \
       .withColumn("oldbalancedest", spark_round(col("oldbalancedest"), 2)) \
       .withColumn("newbalancedest", spark_round(col("newbalancedest"), 2))

# Balance esperado: suma si es CASH_IN (el dinero entra), resta en el resto (el dinero sale)
df = df.withColumn(
    "balance_origen_esperado",
    spark_round(
        when(col("type") == "CASH_IN", col("oldbalanceorg") + col("amount"))
        .otherwise(col("oldbalanceorg") - col("amount")),
        2
    )
)

# Consistencia: redondeo elimina la mayoría del ruido decimal,
# la tolerancia de 1 centavo queda como red de seguridad adicional
df = df.withColumn(
    "saldo_origen_consistente",
    spark_round(spark_abs(col("balance_origen_esperado") - col("newbalanceorig")), 2) <= 0.01
)

df = df.drop("balance_origen_esperado")

# --- Campo derivado: flag de riesgo ---
df = df.withColumn(
    "risk_flag",
    when(
        (col("type").isin("TRANSFER", "CASH_OUT")) &
        (col("amount") > 200000) &
        (spark_round(spark_abs(col("oldbalanceorg") - col("amount")), 2) <= 0.01),
        1
    ).otherwise(0)
)

# --- Escribir en curated, particionado por type ---
df.write.mode("overwrite").partitionBy("type").parquet(
    "s3://banking-etl-portfolio-2026/curated/paysim/"
)

job.commit()