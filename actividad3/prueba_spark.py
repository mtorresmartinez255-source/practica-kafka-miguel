from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("PruebaKafkaMiguel") \
    .config("spark.ui.enabled", "false") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("=== MIGUEL ANGEL TORRES MARTINEZ ===")
print("Version Spark:", spark.version)

spark.range(5).show()

datos = spark.read \
    .format("kafka") \
    .option("kafka.bootstrap.servers",
            "kafka-broker-1:29092") \
    .option("subscribe", "alertas-criticas") \
    .option("startingOffsets", "earliest") \
    .option("endingOffsets", "latest") \
    .load()

datos.selectExpr(
    "CAST(value AS STRING) AS mensaje"
).show(10, truncate=False)

print("TOTAL DE ALERTAS:", datos.count())
print("=== INTEGRACION SPARK-KAFKA CORRECTA ===")

spark.stop()
