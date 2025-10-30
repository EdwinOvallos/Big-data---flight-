# spark_streaming_flight_delay.py
# Proyecto: Análisis de Retrasos de Vuelos con Spark Streaming y Kafka
# Edwin Ovallos


from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count
from pyspark.streaming import StreamingContext
from pyspark.streaming.kafka import KafkaUtils
import json

# 1. CREAR SESIÓN SPARK

spark = SparkSession.builder \
    .appName("Flight Delays Streaming Analysis") \
    .master("local[*]") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("WARN")


# 2. CREAR CONTEXTO DE STREAMING

ssc = StreamingContext(sc, 10)

# 3. CONECTARSE A KAFKA

# Nota: Aseguramos de que Kafka está corriendo en localhost:9092
kafkaStream = KafkaUtils.createDirectStream(
    ssc,
    topics=["flight-delays"],
    kafkaParams={"metadata.broker.list": "localhost:9092"}
)

# 4. PROCESAR DATOS EN TIEMPO REAL

def process_stream(record):
    """
    Función que procesa cada mensaje JSON recibido desde Kafka.
    """
    try:
        data = json.loads(record[1])
        origin = data.get("ORIGIN", "DESCONOCIDO")
        delay = float(data.get("ARR_DELAY", 0))
        return (origin, delay)
    except Exception:
        return ("ERROR", 0.0)

# Parsear cada mensaje del stream
parsed = kafkaStream.map(process_stream)

# Calcular el retraso promedio por aeropuerto en cada ventana
def compute_average(new_values, running_avg):
    if running_avg is None:
        running_avg = (0.0, 0)
    sum_delays = sum(new_values)
    count_delays = len(new_values)
    total_sum = running_avg[0] * running_avg[1] + sum_delays
    total_count = running_avg[1] + count_delays
    return (total_sum / total_count, total_count)

# Mantener el promedio acumulado
ssc.checkpoint("checkpoint_flight_delays")
average_delay = parsed.updateStateByKey(compute_average)

# 5. MOSTRAR RESULTADOS EN CONSOLA

def print_results(rdd):
    results = rdd.collect()
    if results:
        print("\n=== Promedio de Retrasos por Aeropuerto ===")
        for airport, (avg_delay, count_flights) in results:
            print(f"Aeropuerto: {airport} | Promedio: {avg_delay:.2f} | Vuelos: {count_flights}")

average_delay.foreachRDD(print_results)


# 6. INICIAMOS EL STREAMING

print("\n=== Esperando datos desde Kafka topic 'flight-delays' ===")
ssc.start()
ssc.awaitTermination()
