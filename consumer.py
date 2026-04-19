import json
from kafka import KafkaConsumer

latest_data = []

consumer = KafkaConsumer(
    'sensor-data',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

print("Consumer started...")

for message in consumer:
    data = message.value
    latest_data.append(data)

    # keep only last 50 records
    if len(latest_data) > 50:
        latest_data.pop(0)

    print("Processed:", data)