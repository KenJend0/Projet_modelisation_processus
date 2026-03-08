"""
Property Evaluation Service - Evaluation du bien immobilier
Consomme les evenements 'credit_checked' et lance l'evaluation via Celery
"""

from fastapi import FastAPI
from celery import Celery
import pika
import json
import time
import threading
import os

app = FastAPI(
    title="Property Evaluation Service",
    description="Service d'evaluation de la valeur du bien immobilier"
)

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

# Celery client to send tasks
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

def consume_credit_checked():
    """Listen for credit_checked events and dispatch property evaluation"""
    time.sleep(10)  # wait for RabbitMQ
    connection = get_rabbitmq_connection()
    channel = connection.channel()
    channel.queue_declare(queue="credit_checked", durable=True)

    def callback(ch, method, properties, body):
        loan_data = json.loads(body)
        print(f"[Property Service] Received credit_checked: {loan_data['loan_id']}")

        # send task to Celery worker
        celery_app.send_task('tasks.evaluate_property', args=[loan_data])

        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="credit_checked", on_message_callback=callback)
    print("[Property Service] Waiting for credit_checked events...")
    channel.start_consuming()


# --- Start consumer on startup ---

@app.on_event("startup")
def startup():
    """Start the RabbitMQ consumer in a background thread"""
    thread = threading.Thread(target=consume_credit_checked, daemon=True)
    thread.start()


# --- API Endpoints ---

@app.get("/health")
def health():
    """Health check endpoint"""
    return {"status": "ok", "service": "property_service"}
