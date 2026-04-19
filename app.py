import json
import threading
import time
from collections import deque
from fastapi import FastAPI
from kafka import KafkaConsumer
from prometheus_client import Counter, generate_latest
from fastapi.responses import Response
import uvicorn

# ----------------------------
# App Initialization
# ----------------------------
app = FastAPI(title="Real-Time Streaming API", version="2.0")

# ----------------------------
# Thread-safe in-memory storage
# ----------------------------
MAX_LEN = 200
data_buffer = deque(maxlen=MAX_LEN)
buffer_lock = threading.Lock()

# ----------------------------
# Prometheus Metrics
# ----------------------------
REQUEST_COUNT = Counter("api_requests_total", "Total API Requests")

# ----------------------------
# Kafka Consumer Setup
# ----------------------------
consumer = KafkaConsumer(
    "sensor-data",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="latest",
    enable_auto_commit=True,
    group_id="streaming-group"
)

# ----------------------------
# Background Kafka Consumer Thread
# ----------------------------
def consume_stream():
    print("Kafka consumer started...")
    for message in consumer:
        data = message.value

        with buffer_lock:
            data_buffer.append(data)

        print(f"[STREAM] {data}")

# Start consumer thread
threading.Thread(target=consume_stream, daemon=True).start()

# ----------------------------
# Middleware for metrics
# ----------------------------
@app.middleware("http")
async def add_metrics(request, call_next):
    REQUEST_COUNT.inc()
    response = await call_next(request)
    return response

# ----------------------------
# Routes
# ----------------------------

@app.get("/")
def home():
    return {
        "status": "running",
        "message": "Real-Time Streaming API with Kafka"
    }

@app.get("/latest")
def get_latest():
    with buffer_lock:
        return data_buffer[-1] if data_buffer else {}

@app.get("/data")
def get_all_data(limit: int = 20):
    with buffer_lock:
        return list(data_buffer)[-limit:]

@app.get("/stats")
def get_stats():
    with buffer_lock:
        if not data_buffer:
            return {"count": 0}

        temps = [d["temperature"] for d in data_buffer]

        return {
            "total_records": len(data_buffer),
            "avg_temperature": round(sum(temps) / len(temps), 2),
            "max_temperature": max(temps),
            "min_temperature": min(temps)
        }

@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type="text/plain")

# ----------------------------
# Run locally (optional)
# ----------------------------
if __name__ == "__main__":
    uvicorn.run(
        "app:app",
        host="0.0.0.0",
        port=8000,
        workers=1  # keep 1 when using Kafka consumer thread
    )