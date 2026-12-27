
import json

from aiokafka import AIOKafkaProducer

class KafkaEventProducer:

    def __init__(self, bootstrap_servers: str):
        self.bootstrap_servers = bootstrap_servers
        self.producer = None

    async def start(self):
        self.producer = AIOKafkaProducer(
            bootstrap_servers=self.bootstrap_servers,

            # Convert Python dictionaries into JSON bytes
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),

            # Convert message keys into bytes
            key_serializer=lambda key: key.encode("utf-8")
        )

        await self.producer.start()

        print("Kafka Producer connected successfully")

    async def publish_event(
        self,
        topic: str,
        event: dict,
        key: str
    ):
        if self.producer is None:
            raise RuntimeError("Kafka Producer is not initialized")

        metadata = await self.producer.send_and_wait(
            topic=topic,
            value=event,
            key=key
        )

        return {
            "topic": metadata.topic,
            "partition": metadata.partition,
            "offset": metadata.offset
        }

    async def stop(self):
        if self.producer is not None:
            await self.producer.stop()
            self.producer = None

            print("Kafka Producer disconnected")