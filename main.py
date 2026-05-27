"""
Kafka B2B Transaction Platform
================================
Kafka Producer/Consumer + Spring Boot style in Python
Author: Tajudeen Jalaudin
Inspired by Kafka B2B transaction platform at Ahli United Bank, Bahrain
"""

import json
import uuid
from datetime import datetime
from typing import Optional
from fastapi import FastAPI
from pydantic import BaseModel

# In production: pip install kafka-python confluent-kafka
# from kafka import KafkaProducer, KafkaConsumer

app = FastAPI(title="Kafka B2B Transaction Platform", version="1.0.0")

# --- Mock Kafka Message Store ---
MESSAGE_STORE = []

# --- Models ---
class B2BTransaction(BaseModel):
    sender_bank: str
    receiver_bank: str
    amount: float
    currency: str = "AED"
    transaction_type: str  # FX_RATE, PAYMENT, SETTLEMENT, TRADE
    payload: dict
    priority: str = "NORMAL"  # HIGH, NORMAL, LOW

class KafkaMessage(BaseModel):
    topic: str
    message: dict

# --- Mock Kafka Producer ---
class MockKafkaProducer:
    def __init__(self, bootstrap_servers: str = "localhost:9092"):
        self.bootstrap_servers = bootstrap_servers
        print(f"[KafkaProducer] Connected to {bootstrap_servers} (mock mode)")

    def send(self, topic: str, message: dict) -> dict:
        """
        In production:
        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        future = producer.send(topic, value=message)
        result = future.get(timeout=10)
        """
        msg_id = str(uuid.uuid4())
        record = {
            "message_id": msg_id,
            "topic": topic,
            "message": message,
            "timestamp": datetime.utcnow().isoformat(),
            "offset": len(MESSAGE_STORE),
            "partition": 0,
        }
        MESSAGE_STORE.append(record)
        return {"status": "SENT", "message_id": msg_id, "topic": topic}

    def flush(self):
        print("[KafkaProducer] Flushed all messages.")

# --- Mock Kafka Consumer ---
class MockKafkaConsumer:
    def consume(self, topic: str, limit: int = 10) -> list:
        """
        In production:
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers='localhost:9092',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        messages = []
        for msg in consumer:
            messages.append(msg.value)
            if len(messages) >= limit: break
        return messages
        """
        return [m for m in MESSAGE_STORE if m["topic"] == topic][:limit]

producer = MockKafkaProducer()
consumer = MockKafkaConsumer()

# --- Topic Routing ---
TOPIC_MAP = {
    "FX_RATE": "b2b.fx.rates",
    "PAYMENT": "b2b.payments",
    "SETTLEMENT": "b2b.settlement",
    "TRADE": "b2b.trade.messages",
}

# --- Endpoints ---
@app.post("/api/v1/transactions/publish")
def publish_transaction(txn: B2BTransaction):
    """Publish a B2B transaction to the appropriate Kafka topic."""
    topic = TOPIC_MAP.get(txn.transaction_type, "b2b.general")
    message = {
        "transaction_id": str(uuid.uuid4()),
        "sender_bank": txn.sender_bank,
        "receiver_bank": txn.receiver_bank,
        "amount": txn.amount,
        "currency": txn.currency,
        "type": txn.transaction_type,
        "priority": txn.priority,
        "payload": txn.payload,
        "timestamp": datetime.utcnow().isoformat(),
    }
    result = producer.send(topic, message)
    return result

@app.get("/api/v1/transactions/consume/{topic}")
def consume_messages(topic: str, limit: int = 10):
    """Consume messages from a Kafka topic."""
    messages = consumer.consume(topic, limit)
    return {"topic": topic, "count": len(messages), "messages": messages}

@app.get("/api/v1/topics")
def list_topics():
    return {"topics": list(TOPIC_MAP.values())}

@app.get("/health")
def health():
    return {"status": "ok", "messages_in_store": len(MESSAGE_STORE)}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8003, reload=True)
