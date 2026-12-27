
import json

from aiokafka import AIOKafkaConsumer


class KafkaEventConsumer:

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_id: str
    ):
        self.consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,

            # Convert Kafka JSON bytes into Python dictionaries
            value_deserializer=lambda value: json.loads(
                value.decode("utf-8")
            ),

            # Convert Kafka key bytes into strings
            key_deserializer=lambda key: (
                key.decode("utf-8") if key else None
            ),

            # Read from earliest available offset for a new group
            auto_offset_reset="earliest",

            # We'll commit offsets manually after processing
            enable_auto_commit=False
        )

    async def start(self):
        await self.consumer.start()
        print("Kafka Consumer connected successfully")

    async def consume_messages(self):

        print("Listening for surveillance intrusion events...")

        try:
            async for message in self.consumer:

                event = message.value

                print("\n========== INTRUSION EVENT ==========")

                print(f"Topic     : {message.topic}")
                print(f"Partition : {message.partition}")
                print(f"Offset    : {message.offset}")
                print(f"Camera ID : {message.key}")
                print(f"Event ID  : {event['event_id']}")
                print(f"Location  : {event['location']}")
                print(f"Severity  : {event['severity']}")
                print(f"Message   : {event['description']}")

                print("=====================================\n")

                # Commit the offset after processing the event
                await self.consumer.commit()

        except Exception as exc:
            print(f"Kafka Consumer error: {exc}")
            raise

    async def stop(self):
        await self.consumer.stop()
        print("Kafka Consumer disconnected")
