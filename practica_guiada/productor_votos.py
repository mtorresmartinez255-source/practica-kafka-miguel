# Alumno: Miguel Angel Torres Martinez

from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8")
)

candidatos = ["Alice", "Bob", "Charlie", "Diana"]

print("=== MIGUEL ANGEL TORRES MARTINEZ ===")
print("=== SISTEMA DE VOTACIONES ===")

try:
    for i in range(1, 1000):
        id_usuario = f"usuario-{random.randint(1, 5)}"

        mensaje = {
            "id_voto": i,
            "candidato": random.choice(candidatos),
            "origen": "App iOS"
        }

        resultado = producer.send(
            "votos-eurovision",
            key=id_usuario,
            value=mensaje
        ).get(timeout=10)

        print(
            f"Voto #{i} | {id_usuario} | "
            f"{mensaje['candidato']} | "
            f"Particion: {resultado.partition}",
            flush=True
        )

        time.sleep(1)

except KeyboardInterrupt:
    print("\nProductor detenido")

finally:
    producer.close()
