# Apache Kafka - Procesamiento de datos en tiempo real

## Datos del alumno

- Alumno: Miguel Ángel Torres Martínez
- Universidad Politécnica de Querétaro
- Materia: Big Data
- Profesor: Javier Moya

## Descripción

Práctica de procesamiento de datos en tiempo real mediante
Apache Kafka, MongoDB, Python y Spark Structured Streaming.

## Tecnologías utilizadas

- Docker y Docker Compose
- Apache Kafka con KRaft
- Confluent Platform 7.6.15
- MongoDB 7.0
- Python 3.14.4
- Apache Spark 3.5.0
- Scala 2.12.18
- Java 11

## Actividad 1: Enriquecimiento de datos IoT

- productor_iot.py: genera temperaturas de cuatro sensores.
- consumidor_iot.py: agrega ubicación, responsable y timestamp,
  y almacena los documentos en MongoDB.

Resultado final: 70 documentos almacenados.

## Actividad 2: Pipeline de dos topics

- productor_sensor.py: genera telemetría continuamente.
- filtro_alertas.py: selecciona temperaturas superiores a 30 °C.
- consumidor_mongodb.py: almacena las alertas críticas.

Resultado final: 260 alertas válidas y cero registros incorrectos.

## Actividad 3: Spark Structured Streaming

- spark_conteo.py: contabiliza alertas por sensor cada 5 segundos.
- spark_ventana.py: calcula temperaturas medias mediante ventanas
  de 30 segundos, desplazamiento de 10 segundos y watermark
  de 30 segundos.

## Práctica guiada

Se implementó un productor de votos y tres consumidores.
Se comprobó la redistribución automática de particiones
al desconectar uno de los consumidores.

## Inicio de servicios

docker compose up -d

## Entorno Python

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

## Configuración de Spark

Se utilizó un contenedor existente llamado modulo2-master
con Spark 3.5.0.

El conector utilizado fue:

org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0

El contenedor Spark debe estar conectado a la red Docker
practica-kafka-miguel_default.

## Conclusión

Se comprobó el funcionamiento de Kafka para la transmisión
de eventos, el enriquecimiento de información, el filtrado
de alertas y el análisis de datos en tiempo real mediante Spark.
