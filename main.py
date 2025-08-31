import asyncio
import json
from typing import Any, Dict

from mcp.server.fastmcp import FastMCP
from confluent_kafka import Producer, Consumer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

# Load Kafka configuration (use your client.properties values)
KAFKA_CONFIG = {
    "bootstrap.servers": "your-bootstrap-server:9092",
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": "your-username",
    "sasl.password": "your-password",
    "client.id": "mcp-server",
    "session.timeout.ms": 180000,
}

mcp = FastMCP("kafka-mcp")

def get_admin():
    return AdminClient(KAFKA_CONFIG)

def get_producer():
    return Producer(KAFKA_CONFIG)

def get_consumer(group_id="mcp-consumer"):
    cfg = KAFKA_CONFIG.copy()
    cfg.update({
        "group.id": group_id,
        "auto.offset.reset": "earliest"
    })
    return Consumer(cfg)

# ---- TOOLS ---- #

@mcp.tool()
async def list_topics() -> Dict[str, Any]:
    """List all topics in the Kafka cluster."""
    admin = get_admin()
    md = admin.list_topics(timeout=10)
    return {"topics": list(md.topics.keys())}

@mcp.tool()
async def describe_topic(topic: str) -> Dict[str, Any]:
    """Describe a Kafka topic."""
    admin = get_admin()
    md = admin.list_topics(timeout=10)
    if topic not in md.topics:
        return {"error": f"Topic '{topic}' not found"}
    t = md.topics[topic]
    return {
        "topic": topic,
        "partitions": {p.id: {"leader": p.leader, "replicas": [r for r in p.replicas]} for p in t.partitions.values()},
    }

@mcp.tool()
async def create_topic(topic: str, num_partitions: int = 1, replication_factor: int = 3) -> Dict[str, Any]:
    """Create a new Kafka topic."""
    admin = get_admin()
    new_topic = NewTopic(topic, num_partitions=num_partitions, replication_factor=replication_factor)
    fs = admin.create_topics([new_topic])
    try:
        fs[topic].result()
        return {"status": "success", "topic": topic}
    except Exception as e:
        return {"status": "error", "message": str(e)}

@mcp.tool()
async def produce_message(topic: str, key: str = None, value: str = None) -> Dict[str, Any]:
    """Produce a message to a Kafka topic."""
    producer = get_producer()
    try:
        producer.produce(topic, key=key.encode() if key else None, value=value.encode() if value else None)
        producer.flush()
        return {"status": "success", "topic": topic, "key": key, "value": value}
    except Exception as e:
        return {"status": "error", "message": str(e)}

@mcp.tool()
async def consume_messages(topic: str, group_id: str = "mcp-consumer", max_messages: int = 5) -> Dict[str, Any]:
    """Consume messages from a Kafka topic."""
    consumer = get_consumer(group_id)
    consumer.subscribe([topic])
    messages = []
    try:
        for _ in range(max_messages):
            msg = consumer.poll(5)
            if msg is None:
                break
            if msg.error():
                raise KafkaException(msg.error())
            messages.append({
                "key": msg.key().decode() if msg.key() else None,
                "value": msg.value().decode() if msg.value() else None,
                "partition": msg.partition(),
                "offset": msg.offset()
            })
    finally:
        consumer.close()

    return {"topic": topic, "messages": messages}

# ---- MAIN ---- #
if __name__ == "__main__":
    asyncio.run(mcp.run())
