import os
import asyncio
from contextlib import asynccontextmanager, suppress

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request

from aiokafka.errors import KafkaError

from app.consumers.kafka_consumer import KafkaEventConsumer
from app.producers.kafka_producers import KafkaEventProducer
from app.schemas.events import IntrusionEventRequest, IntrusionEvent


# load environment variables from .env file
load_dotenv()


APP_NAME = os.getenv(
    "APP_NAME",
    "Security Surveillance Event Proccessing",
)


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


@asynccontextmanager
async def lifespan(app: FastAPI):

    # Start Kafka Producer
    producer = KafkaEventProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS
    )

    await producer.start()

    app.state.kafka_producer = producer

    # Start Kafka Consumer
    consumer = KafkaEventConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        topic=INTRUSION_TOPIC,
        group_id=KAFKA_CONSUMER_GROUP
    )

    await consumer.start()

    app.state.kafka_consumer = consumer

    # Run consumer in background
    consumer_task = asyncio.create_task(
        consumer.consume_messages()
    )

    try:
        yield

    finally:
        # Stop consumer gracefully
        consumer_task.cancel()

        with suppress(asyncio.CancelledError):
            await consumer_task

        await consumer.stop()

        # Stop producer
        await producer.stop()


app = FastAPI(
    title=APP_NAME,
    description="This is a FastAPI application that processes security surveillance events using Kafka.",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/")
async def root():
    return {
        "message": "Security Surveillance API is running",
        "application": APP_NAME
    }

@app.get("/health")
async def health_check(request: Request):

    producer = getattr(
        request.app.state,
        "kafka_producer",
        None
    )

    return {
        "status": "UP",
        "service": "FastAPI",
        "kafka_connected": producer is not None
    }

@app.post("/api/events/intrusion")
async def publish_intrusion_event(
    event_request: IntrusionEventRequest,
    request: Request
):

    producer = request.app.state.kafka_producer

    try:

        event = IntrusionEvent(
            **event_request.model_dump()
        )

        result = await producer.publish_event(
            topic=INTRUSION_TOPIC,
            event=event.model_dump(mode="json"),
            key=event.camera_id
        )

        return {
            "status": "success",
            "message": "Intrusion event published to Kafka",
            "event": event.model_dump(mode="json"),
            "kafka": result
        }

    except (KafkaError, RuntimeError) as exc:

        raise HTTPException(
            status_code=503,
            detail=f"Failed to publish event to Kafka: {str(exc)}"
        )
