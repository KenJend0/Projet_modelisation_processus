"""
Decision Service - Prise de decision
Consomme 'property_evaluated' et decide si le pret est accepte ou refuse
Regle : credit_score > 600 ET property_value > loan_amount => approved
"""

from fastapi import FastAPI
import pika
import json
import time
import threading
import os

app = FastAPI(
    title="Decision Service",
    description="Service de decision d'approbation ou rejet du pret"
)

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

# Store decisions in memory
decisions = {}


# --- RabbitMQ helpers ---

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


def publish_event(queue_name, message):
    """Publish a message to RabbitMQ"""
    connection = get_rabbitmq_connection()
    channel = connection.channel()
    channel.queue_declare(queue=queue_name, durable=True)
    channel.basic_publish(
        exchange='',
        routing_key=queue_name,
        body=json.dumps(message),
        properties=pika.BasicProperties(delivery_mode=2)
    )
    connection.close()
    print(f"[Decision Service] Event sent to '{queue_name}'")


# --- Decision logic ---

def make_decision(loan_data):
    """
    Simple decision rule:
    - if credit_score > 600 AND property_value > loan_amount -> approved
    - otherwise -> rejected
    """
    credit_score = loan_data.get("credit_score", 0)
    property_value = loan_data.get("property_value", 0)
    loan_amount = loan_data.get("loan_amount", 0)

    if credit_score > 600 and property_value > loan_amount:
        return "approved"
    else:
        return "rejected"


# --- RabbitMQ Consumer ---

def consume_property_evaluated():
    """Listen for property evaluation results and make decision"""
    time.sleep(10)
    connection = get_rabbitmq_connection()
    channel = connection.channel()
    channel.queue_declare(queue="property_evaluated", durable=True)

    def callback(ch, method, properties, body):
        loan_data = json.loads(body)
        loan_id = loan_data["loan_id"]
        print(f"[Decision Service] Received property_evaluated: {loan_id}")

        # make the decision
        decision = make_decision(loan_data)
        print(f"[Decision Service] Loan {loan_id}: {decision}")

        result = {
            **loan_data,
            "decision": decision,
            "status": "decided"
        }

        # save decision
        decisions[loan_id] = result

        # send notification to dashboard
        publish_event("loan_updates", {
            "loan_id": loan_id,
            "client_name": loan_data["client_name"],
            "loan_amount": loan_data["loan_amount"],
            "credit_score": loan_data.get("credit_score"),
            "property_value": loan_data.get("property_value"),
            "decision": decision,
            "status": "decided",
            "message": f"Pret {loan_id}: {'APPROUVE' if decision == 'approved' else 'REFUSE'}"
        })

        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="property_evaluated", on_message_callback=callback)
    print("[Decision Service] Waiting for property_evaluated events...")
    channel.start_consuming()


# --- Start consumer on startup ---

@app.on_event("startup")
def startup():
    thread = threading.Thread(target=consume_property_evaluated, daemon=True)
    thread.start()


# --- API Endpoints ---

@app.get("/decision/{loan_id}")
def get_decision(loan_id: str):
    """Get decision for a loan"""
    if loan_id in decisions:
        return decisions[loan_id]
    return {"error": "Decision non trouvee"}


@app.get("/health")
def health():
    return {"status": "ok", "service": "decision_service"}
