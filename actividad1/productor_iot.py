# Alumno: Miguel Angel Torres Martinez
# Actividad 1 - Productor IoT

from kafka import KafkaProducer
import json
import random
import time

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

sensores = ["S-01", "S-02", "S-03", "S-04"]

print("=== MIGUEL ANGEL TORRES MARTINEZ ===")
print("=== PRODUCTOR IOT ===")

try:
    while True:
        mensaje = {
            "sensor_id": random.choice(sensores),
            "temperatura": round(random.uniform(15, 38), 2)
        }

        producer.send(
            "telemetria-iot",
            value=mensaje
        ).get(timeout=10)

        print("Enviado:", mensaje, flush=True)

        time.sleep(2)

except KeyboardInterrupt:
    print("\nProductor detenido")

finally:
    producer.close()
