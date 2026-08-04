import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, when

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

df = df.withColumn(
    "saldo_origen_consistente",
    when(
        (col("oldbalanceorg") - col("amount")) == col("newbalanceorig"), True
    ).otherwise(False)
)

# --- Campo derivado: flag de riesgo ---
df = df.withColumn(
    "risk_flag",
    when(
        (col("type").isin("TRANSFER", "CASH_OUT")) &
        (col("amount") > 200000) &
        ((col("oldbalanceorg") - col("amount")) == 0),
        1
    ).otherwise(0)
)

# --- Escribir en curated, particionado por type ---
df.write.mode("overwrite").partitionBy("type").parquet(
    "s3://banking-etl-portfolio-2026/curated/paysim/"
)

job.commit()