# Proyecto de Análisis de Retrasos de Vuelos con Apache Spark y Kafka

## Descripción del Proyecto
Este proyecto implementa un sistema de procesamiento batch y en tiempo real para analizar retrasos de vuelos en aerolíneas de Estados Unidos.  
Se utiliza Apache Spark para el análisis de datos y Apache Kafka para la simulación de flujo de datos en streaming.

El conjunto de datos proviene de la pagina Kaggle:  
[U.S. Flight Delays Dataset](https://www.kaggle.com/datasets/usdot/flight-delays)

---

## Objetivos
- Cargar y limpiar el conjunto de datos de vuelos (procesamiento batch).  
- Calcular estadísticas como el retraso promedio por aerolínea.  
- Configurar un flujo de datos en Kafka para simular llegadas de vuelos en tiempo real.  
- Implementar un consumidor Spark Streaming que procese los mensajes en vivo.


## Arquitectura de la Solución

El sistema se basa en una arquitectura Lambda simple, que combina dos modos de procesamiento:

1. Batch (por lotes) 
   - Usa Spark SQL / DataFrames.  
   - Carga el dataset completo (`flights.csv`).  
   - Limpia los datos (elimina nulos) y calcula el retraso promedio por aerolínea.  
   - Guarda los resultados en `/home/vboxuser/resultados_batch/`.

2. Streaming (tiempo real) 
   - Kafka Producer: envía filas del dataset una por una como eventos JSON.  
   - Kafka Broker: canaliza los mensajes al topic `flight-delays`.  
   - Spark Streaming: consume los mensajes, calcula estadísticas y muestra resultados en consola en tiempo real.


## Flujo de Datos


-CSV (Kaggle Dataset)

-Kafka Producer (Python)

-Kafka Topic: flight-delays

-Spark Streaming (consumidor)

-Resultados: retrasos promedio, conteos, estadísticas


# Requisitos del Entorno

- Python 3.10+
- Apache Spark 3.5+
- Apache Kafka 3.6+
- Java 11+
- Bibliotecas Python:
  ```bash
  pip install kafka-python pyspark pandas

