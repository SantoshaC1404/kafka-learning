import os

from fastapi import FastAPI
from dotenv import load_dotenv

# load environment variables from .env file
load_dotenv()

APP_NAME = os.getenv(
    "APP_NAME",
    "Security Surveillance Event Proccessing",
)

app = FastAPI(
    title=APP_NAME,
    description="This is a FastAPI application that processes security surveillance events using Kafka.",
    version="1.0.0",
)


@app.get("/")
async def root():
    return {
        "message": f"Welcome to {APP_NAME}!",
        "application": APP_NAME,
    }


@app.get("/health")
async def health_check():
    return {
        "status": "UP",
        "service": "FastAPI",
        "kafka_configured": bool(os.getenv("KAFKA_BOOTSTRAP_SERVERS")),
    }
