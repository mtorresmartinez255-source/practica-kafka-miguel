# Alumno: Miguel Angel Torres Martinez
# Actividad 3 - Conteo de alertas por sensor

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)

spark = SparkSession.builder \
    .appName("ConteoAlertasMiguel") \
    .config("spark.ui.enabled", "false") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("=== MIGUEL ANGEL TORRES MARTINEZ ===")
print("=== CONTEO DE ALERTAS POR SENSOR ===")

schema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType())
])

datos = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka-broker-1:29092") \
    .option("subscribe", "alertas-criticas") \
    .option("startingOffsets", "earliest") \
    .load()

alertas = datos.select(
    from_json(
        col("value").cast("string"), schema
    ).alias("datos")
).select("datos.*")

conteo = alertas.groupBy("sensor_id").count()

query = conteo.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="5 seconds") \
    .start()

query.awaitTermination()
