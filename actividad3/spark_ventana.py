# Alumno: Miguel Angel Torres Martinez
# Actividad 3 - Ventanas temporales

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, to_timestamp,
    window, avg, round
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)

spark = SparkSession.builder \
    .appName("VentanasTemperaturaMiguel") \
    .config("spark.ui.enabled", "false") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.sql.session.timeZone", "America/Mexico_City") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("=== MIGUEL ANGEL TORRES MARTINEZ ===")
print("=== TEMPERATURA MEDIA POR VENTANA ===")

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

alertas = alertas.withColumn(
    "tiempo_evento",
    to_timestamp(col("timestamp"))
)

resultado = alertas \
    .withWatermark("tiempo_evento", "30 seconds") \
    .groupBy(
        window(col("tiempo_evento"), "30 seconds", "10 seconds"),
        col("sensor_id")
    ) \
    .agg(
        round(avg("temperatura"), 2).alias("temp_media")
    )

query = resultado.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .option("numRows", 50) \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()
