# Alumno: Miguel Angel Torres Martinez

from kafka import KafkaConsumer
import json
import sys

nombre = sys.argv[1] if len(sys.argv) > 1 else "Consumidor"

consumer = KafkaConsumer(
    "votos-eurovision",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-escrutinio",
    client_id=nombre,
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    key_deserializer=lambda k: k.decode("utf-8") if k else None
)

print("=== MIGUEL ANGEL TORRES MARTINEZ ===")
print(f"=== {nombre} ACTIVO ===")

try:
    for mensaje in consumer:
        print(
            f"{nombre} | "
            f"Voto #{mensaje.value['id_voto']} | "
            f"Particion: {mensaje.partition} | "
            f"Offset: {mensaje.offset} | "
            f"{mensaje.key} -> {mensaje.value['candidato']}",
            flush=True
        )

except KeyboardInterrupt:
    print(f"\n{nombre} detenido")

finally:
    consumer.close()
