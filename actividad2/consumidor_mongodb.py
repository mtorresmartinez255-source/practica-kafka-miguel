# Alumno: Miguel Angel Torres Martinez
# Actividad 2 - Almacenamiento de alertas

from kafka import KafkaConsumer
from pymongo import MongoClient
import json

mongo = MongoClient("mongodb://localhost:27017/")

coleccion = mongo["kafka_miguel"]["alertas_temperatura"]

consumer = KafkaConsumer(
    "alertas-criticas",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-mongodb-miguel",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

print("=== MIGUEL ANGEL TORRES MARTINEZ ===")
print("=== CONSUMIDOR MONGODB ===")

try:
    for mensaje in consumer:
        datos = mensaje.value

        coleccion.insert_one(datos.copy())

        consumer.commit()

        print("ALERTA GUARDADA:", datos, flush=True)

except KeyboardInterrupt:
    print("\nConsumidor detenido")

finally:
    consumer.close()
    mongo.close()
