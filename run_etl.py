from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder \
    .appName("Transporte Cluster ETL") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minio") \
    .config("spark.hadoop.fs.s3a.secret.key", "minio123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

# Leer el archivo CSV desde MinIO
df = spark.read.csv(
    "s3a://transporte/transportes.csv",
    header=True,
    inferSchema=True
)

# Limpieza: filtramos distancia negativa, pasajeros negativos o ruta vacía
df = df.filter(
    (col("distance_km") > 0) &
    (col("passengers") > 0) &
    (col("route_id").isNotNull())
)

# Calculamos la duración
df = df.withColumn(
    "duration_minutes",
    (unix_timestamp("end_time") - unix_timestamp("start_time")) / 60
)

# Paralelismo según ciudad
df = df.repartition("city")

# Calcular métricas: total de pasajeros y duración promedio
result = df.groupBy("city", "route_id") \
    .agg(
        sum("passengers").alias("total_passengers"),
        avg("duration_minutes").alias("avg_duration")
    )

# Guardar como parquet particionado por ciudad en MinIO
result.write \
    .mode("overwrite") \
    .partitionBy("city") \
    .parquet("s3a://transporte/parquet/")

print("ETL ejecutado correctamente en cluster Spark")
