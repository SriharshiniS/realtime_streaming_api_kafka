import json
import time
import random
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def generate_sensor_data():
    return {
        "device_id": f"device_{random.randint(1,5)}",
        "temperature": round(random.uniform(20, 45), 2),
        "humidity": round(random.uniform(30, 80), 2),
        "pressure": round(random.uniform(950, 1050), 2),
        "timestamp": time.time()
    }

while True:
    data = generate_sensor_data()
    producer.send("sensor-data", data)
    print("Sent:", data)
    time.sleep(1)