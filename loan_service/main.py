"""
Loan Service - Service de gestion des demandes de pret
Recoit les demandes, cree un dossier et publie un evenement loan_created
"""

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import pika
import json
import uuid
import time
import os

app = FastAPI(
    title="Loan Service",
    description="Service de creation et suivi des demandes de pret immobilier"
)

# Allow CORS for the dashboard
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# Store loans in memory (simple dict)
loans = {}

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")


# --- Request model ---
class LoanRequest(BaseModel):
    client_name: str
    loan_amount: float
    property_address: str


# --- RabbitMQ helper functions ---

def get_rabbitmq_connection():
    """Connect to RabbitMQ with retries"""
    for i in range(10):
        try:
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBITMQ_HOST)
            )
            return connection
        except Exception:
            print(f"RabbitMQ not ready, retry {i+1}/10...")
            time.sleep(5)
    raise Exception("Cannot connect to RabbitMQ")


def publish_event(queue_name, message):
    """Publish a message to a RabbitMQ queue"""
    connection = get_rabbitmq_connection()
    channel = connection.channel()
    # durable=True so messages survive a RabbitMQ restart
    channel.queue_declare(queue=queue_name, durable=True)
    channel.basic_publish(
        exchange='',
        routing_key=queue_name,
        body=json.dumps(message),
        properties=pika.BasicProperties(delivery_mode=2)  # persistent message
    )
    connection.close()
    print(f"[Loan Service] Event sent to '{queue_name}'")


# --- API Endpoints ---

@app.post("/loan")
def create_loan(request: LoanRequest):
    """Create a new loan request"""
    # generate unique id
    loan_id = str(uuid.uuid4())[:8]

    loan = {
        "loan_id": loan_id,
        "client_name": request.client_name,
        "loan_amount": request.loan_amount,
        "property_address": request.property_address,
        "status": "created"
    }

    # save in memory
    loans[loan_id] = loan

    # send event to RabbitMQ -> credit service will pick it up
    publish_event("loan_created", loan)

    # also send status update for the dashboard
    publish_event("loan_updates", {
        "loan_id": loan_id,
        "status": "created",
        "message": f"Demande de pret creee pour {request.client_name}"
    })

    return {"message": "Demande de pret creee", "loan": loan}


@app.get("/loan/{loan_id}")
def get_loan(loan_id: str):
    """Get loan details by ID"""
    if loan_id in loans:
        return loans[loan_id]
    return {"error": "Pret non trouve"}


@app.get("/loans")
def get_all_loans():
    """Get all loans"""
    return list(loans.values())
