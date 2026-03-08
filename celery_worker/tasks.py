"""
Celery Tasks - Taches asynchrones
- check_credit : verification du score de credit
- evaluate_property : evaluation du bien immobilier
- generate_repayment_schedule : calendrier de remboursement
"""

import time
import random
import json
import os
import pika
from celery_app import celery_app

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")


# --- RabbitMQ helper ---

def publish_event(queue_name, message):
    """Publish a message to RabbitMQ"""
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_HOST)
    )
    channel = connection.channel()
    channel.queue_declare(queue=queue_name, durable=True)
    channel.basic_publish(
        exchange='',
        routing_key=queue_name,
        body=json.dumps(message),
        properties=pika.BasicProperties(delivery_mode=2)
    )
    connection.close()
    print(f"[Celery Worker] Event published to '{queue_name}'")


# --- Task 1 : Credit Check ---

@celery_app.task(name='tasks.check_credit')
def check_credit(loan_data):
    """
    Verification du score de credit (simule)
    Prend 3 secondes pour simuler un traitement
    """
    print(f"[Celery] Checking credit for {loan_data['client_name']}...")
    time.sleep(3)  # simulate processing time

    # generate random credit score between 300 and 900
    credit_score = random.randint(300, 900)

    result = {
        **loan_data,
        "credit_score": credit_score,
        "status": "credit_checked"
    }

    # send result to property evaluation service
    publish_event("credit_checked", result)

    # notify dashboard
    publish_event("loan_updates", {
        "loan_id": loan_data["loan_id"],
        "status": "credit_checked",
        "credit_score": credit_score,
        "message": f"Credit verifie pour {loan_data['client_name']}: score = {credit_score}"
    })

    print(f"[Celery] Credit check done: score = {credit_score}")
    return result


# --- Task 2 : Property Evaluation ---

@celery_app.task(name='tasks.evaluate_property')
def evaluate_property(loan_data):
    """
    Evaluation du bien immobilier (simulee)
    Peut echouer aleatoirement (10% de chance) pour tester la compensation
    """
    print(f"[Celery] Evaluating property: {loan_data['property_address']}...")
    time.sleep(3)  # simulate processing time

    try:
        # simulate occasional failure (10% chance)
        if random.random() < 0.1:
            raise Exception("Erreur lors de l'evaluation du bien")

        # generate random property value
        property_value = random.randint(100000, 500000)

        result = {
            **loan_data,
            "property_value": property_value,
            "status": "property_evaluated"
        }

        # send to decision service
        publish_event("property_evaluated", result)

        # notify dashboard
        publish_event("loan_updates", {
            "loan_id": loan_data["loan_id"],
            "status": "property_evaluated",
            "property_value": property_value,
            "message": f"Bien evalue a {property_value} EUR"
        })

        print(f"[Celery] Property evaluated: {property_value} EUR")
        return result

    except Exception as e:
        # === COMPENSATION ===
        # if property evaluation fails, cancel and reject the loan
        print(f"[Celery] ERROR: {e}")
        print("[Celery] Compensation: annulation de l'evaluation du credit")

        # send rejection notification
        publish_event("loan_updates", {
            "loan_id": loan_data["loan_id"],
            "status": "error",
            "decision": "rejected",
            "message": f"Erreur: {str(e)} - Pret rejete (compensation)"
        })

        return {"error": str(e), "loan_id": loan_data["loan_id"]}


# --- Task 3 : Repayment Schedule ---

@celery_app.task(name='tasks.generate_repayment_schedule')
def generate_repayment_schedule(loan_data):
    """
    Generation du calendrier de remboursement
    Calcule les mensualites pour les 12 premiers mois
    """
    print(f"[Celery] Generating repayment schedule for loan {loan_data['loan_id']}...")
    time.sleep(2)

    loan_amount = loan_data["loan_amount"]
    duration_months = 240  # 20 years
    interest_rate = 0.035  # 3.5% annual
    monthly_rate = interest_rate / 12

    # monthly payment formula
    monthly_payment = loan_amount * (monthly_rate / (1 - (1 + monthly_rate) ** -duration_months))
    monthly_payment = round(monthly_payment, 2)

    # generate first 12 months
    schedule = []
    remaining = loan_amount
    for month in range(1, 13):
        interest = round(remaining * monthly_rate, 2)
        principal = round(monthly_payment - interest, 2)
        remaining = round(remaining - principal, 2)
        schedule.append({
            "month": month,
            "payment": monthly_payment,
            "principal": principal,
            "interest": interest,
            "remaining": remaining
        })

    result = {
        "loan_id": loan_data["loan_id"],
        "monthly_payment": monthly_payment,
        "duration_months": duration_months,
        "schedule_first_year": schedule
    }

    print(f"[Celery] Schedule generated: {monthly_payment} EUR/month")
    return result
