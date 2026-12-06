# Alumno: Miguel Angel Torres Martinez
# Actividad 1 - Enriquecimiento de datos

from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import json

sensores_info = {
    "S-01": {
        "ubicacion": "Invernadero Norte",
        "responsable": "Ana"
    },
    "S-02": {
        "ubicacion": "Invernadero Sur",
        "responsable": "Pedro"
    },
    "S-03": {
        "ubicacion": "Almacen Semillas",
        "responsable": "Laura"
    },
    "S-04": {
        "ubicacion": "Zona de Cuarentena",
        "responsable": "Marc"
    }
}

mongo = MongoClient("mongodb://localhost:27017/")
coleccion = mongo["kafka_miguel"]["telemetria_enriquecida"]

consumer = KafkaConsumer(
    "telemetria-iot",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-iot-miguel",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

print("=== MIGUEL ANGEL TORRES MARTINEZ ===")
print("=== CONSUMIDOR IOT ===")

try:
    for mensaje in consumer:
        datos = mensaje.value
        sensor_id = datos["sensor_id"]

        documento = {
            "sensor_id": sensor_id,
            "temperatura": datos["temperatura"],
            "ubicacion": sensores_info[sensor_id]["ubicacion"],
            "responsable": sensores_info[sensor_id]["responsable"],
            "timestamp": datetime.now().isoformat()
        }

        coleccion.insert_one(documento.copy())
        consumer.commit()

        print("Guardado en MongoDB:", documento, flush=True)

except KeyboardInterrupt:
    print("\nConsumidor detenido")

finally:
    consumer.close()
    mongo.close()
