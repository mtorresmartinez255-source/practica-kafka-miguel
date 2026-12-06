# Alumno: Miguel Angel Torres Martinez
# Actividad 2 - Productor de sensores

from kafka import KafkaProducer
from datetime import datetime
import random
import time
import json

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

sensores = ["S-01", "S-02", "S-03", "S-04"]

print("=== MIGUEL ANGEL TORRES MARTINEZ ===")
print("=== PRODUCTOR DE SENSORES ===")

try:
    while True:
        mensaje = {
            "sensor_id": random.choice(sensores),
            "temperatura": round(random.uniform(15, 38), 2),
            "timestamp": datetime.now().isoformat()
        }

        producer.send(
            "telemetria-bruta",
            value=mensaje
        ).get(timeout=10)

        print("Enviado:", mensaje, flush=True)

        time.sleep(1)

except KeyboardInterrupt:
    print("\nProductor detenido")

finally:
    producer.close()
