
import asyncio
import os

from dotenv import load_dotenv

from app.consumers.kafka_consumer import KafkaEventConsumer


load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:19092"
)

INTRUSION_TOPIC = os.getenv(
    "KAFKA_INTRUSION_TOPIC",
    "surveillance-intrusion-events"
)

KAFKA_CONSUMER_GROUP = os.getenv(
    "KAFKA_CONSUMER_GROUP",
    "surveillance-intrusion-consumer-group"
)


async def main():
    consumer = KafkaEventConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        topic=INTRUSION_TOPIC,
        group_id=KAFKA_CONSUMER_GROUP
    )

    await consumer.start()

    try:
        await consumer.consume_messages()
    finally:
        await consumer.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStandalone Kafka Consumer stopped.")
