# flight_producer.py
# Proyecto: Productor de datos de vuelos hacia Kafka
# Autor: Edwin Ovallos


from kafka import KafkaProducer
import pandas as pd
import json
import time

# 1. CONFIGURACIÓN DEL PRODUCTOR KAFKA

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic_name = "flight-delays"

# 2. CARGAR EL CONJUNTO DE DATOS
csv_path = "/home/vboxuser/flight-delays.csv"

print("Cargando datos de vuelos...")
df = pd.read_csv(csv_path)

# Para evitar saturar el envío, tomamos una muestra
df = df[['FL_DATE', 'OP_CARRIER', 'ORIGIN', 'DEST', 'DEP_DELAY', 'ARR_DELAY']].head(500)

print(f"Total de registros a enviar: {len(df)}")


# 3. ENVIAR MENSAJES A KAFKA

for _, row in df.iterrows():
    message = {
        "FL_DATE": str(row['FL_DATE']),
        "OP_CARRIER": str(row['OP_CARRIER']),
        "ORIGIN": str(row['ORIGIN']),
        "DEST": str(row['DEST']),
        "DEP_DELAY": float(row['DEP_DELAY']) if not pd.isna(row['DEP_DELAY']) else 0,
        "ARR_DELAY": float(row['ARR_DELAY']) if not pd.isna(row['ARR_DELAY']) else 0
    }
    producer.send(topic_name, message)
    print(f"📤 Enviado: {message}")
    time.sleep(0.5)  # Espera medio segundo entre mensajes (simula flujo en tiempo real)

producer.flush()
producer.close()

print("\n✅ Envío completado. Todos los datos fueron enviados al topic 'flight-delays'.")
