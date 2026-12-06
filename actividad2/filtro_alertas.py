# Alumno: Miguel Angel Torres Martinez
# Actividad 2 - Filtro de alertas

from kafka import KafkaConsumer, KafkaProducer
import json

consumer = KafkaConsumer(
    "telemetria-bruta",
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-filtro-miguel",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

print("=== MIGUEL ANGEL TORRES MARTINEZ ===")
print("=== FILTRO DE ALERTAS ===")
print("Umbral: temperatura superior a 30 C")

try:
    for mensaje in consumer:
        datos = mensaje.value
        temperatura = datos["temperatura"]

        if temperatura > 30:
            producer.send(
                "alertas-criticas",
                value=datos
            ).get(timeout=10)

            print("ALERTA CRITICA:", datos, flush=True)

        else:
            print("DESCARTADO:", datos, flush=True)

        consumer.commit()

except KeyboardInterrupt:
    print("\nFiltro detenido")

finally:
    consumer.close()
    producer.close()
