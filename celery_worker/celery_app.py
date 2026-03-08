"""
Configuration Celery
Broker : RabbitMQ
"""

import os
from celery import Celery

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

# create Celery app with RabbitMQ as broker
celery_app = Celery(
    'tasks',
    broker=f'amqp://guest:guest@{RABBITMQ_HOST}:5672//',
    include=['tasks']  # import tasks module
)

# configuration
celery_app.conf.update(
    task_serializer='json',
    accept_content=['json'],
    result_serializer='json',
    timezone='Europe/Paris',
    enable_utc=True,
    broker_connection_retry_on_startup=True,
)
