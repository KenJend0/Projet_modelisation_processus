"""
Credit Check Service - Verification du credit
Consomme les evenements 'loan_created' et lance la verification via Celery
"""

from fastapi import FastAPI
from celery import Celery
import pika
import json
import time
import threading
import os

app = FastAPI(
    title="Credit Check Service",
    description="Service de verification du score de credit"
)

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

# Celery client - used to send tasks to the celery worker
celery_app = Celery('tasks', broker=f'amqp://guest:guest@{RABBITMQ_HOST}:5672//')


# --- RabbitMQ helper ---

def get_rabbitmq_connection():
    """Connect to RabbitMQ with retries"""
    for i in range(10):
        try:
            return pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBITMQ_HOST)
            )
        except Exception:
            print(f"RabbitMQ not ready, retry {i+1}/10...")
            time.sleep(5)
    raise Exception("Cannot connect to RabbitMQ")


# --- RabbitMQ Consumer ---

def consume_loan_created():
    """Listen for loan_created events and dispatch credit check task"""
    time.sleep(10)  # wait for RabbitMQ to be fully ready
    connection = get_rabbitmq_connection()
    channel = connection.channel()
    channel.queue_declare(queue="loan_created", durable=True)

    def callback(ch, method, properties, body):
        loan_data = json.loads(body)
        print(f"[Credit Service] Received loan_created: {loan_data['loan_id']}")

        # send task to Celery worker (async)
        celery_app.send_task('tasks.check_credit', args=[loan_data])

        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="loan_created", on_message_callback=callback)
    print("[Credit Service] Waiting for loan_created events...")
    channel.start_consuming()


# --- Start consumer on startup ---

@app.on_event("startup")
def startup():
    """Start the RabbitMQ consumer in a background thread"""
    thread = threading.Thread(target=consume_loan_created, daemon=True)
    thread.start()


# --- API Endpoints ---

@app.get("/health")
def health():
    """Health check endpoint"""
    return {"status": "ok", "service": "credit_service"}
