"""
Notification Service - Notifications en temps reel
Consomme les mises a jour et les envoie via WebSocket + SSE
Sert aussi le dashboard HTML
"""

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
import pika
import json
import time
import threading
import asyncio
import os

app = FastAPI(
    title="Notification Service",
    description="Service de notification en temps reel via WebSocket et SSE"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

# connected WebSocket clients
connected_clients = []

# store all notifications
notifications = []

# asyncio event loop reference (for thread-safe WebSocket sends)
main_loop = None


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


# --- Broadcast to WebSocket clients ---

async def broadcast(message):
    """Send a message to all connected WebSocket clients"""
    for client in connected_clients[:]:
        try:
            await client.send_text(message)
        except Exception:
            connected_clients.remove(client)


# --- RabbitMQ Consumer ---

def consume_loan_updates():
    """Listen for all loan status updates"""
    time.sleep(10)  # wait for RabbitMQ
    connection = get_rabbitmq_connection()
    channel = connection.channel()
    channel.queue_declare(queue="loan_updates", durable=True)

    def callback(ch, method, properties, body):
        data = json.loads(body)
        print(f"[Notification Service] Update received: {data}")

        # store notification
        notifications.append(data)

        # broadcast to WebSocket clients (thread-safe)
        if main_loop:
            asyncio.run_coroutine_threadsafe(
                broadcast(json.dumps(data)),
                main_loop
            )

        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="loan_updates", on_message_callback=callback)
    print("[Notification Service] Waiting for loan_updates...")
    channel.start_consuming()


# --- Startup ---

@app.on_event("startup")
def startup():
    global main_loop
    main_loop = asyncio.get_event_loop()
    # start consumer in background thread
    thread = threading.Thread(target=consume_loan_updates, daemon=True)
    thread.start()


# --- WebSocket Endpoint ---

@app.websocket("/ws/updates")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket endpoint for real-time notifications"""
    await websocket.accept()
    connected_clients.append(websocket)
    print(f"[Notification] Client connected. Total: {len(connected_clients)}")
    try:
        while True:
            # keep connection alive, wait for messages from client
            await websocket.receive_text()
    except WebSocketDisconnect:
        connected_clients.remove(websocket)
        print(f"[Notification] Client disconnected. Total: {len(connected_clients)}")


# --- SSE Endpoint (Server-Sent Events) ---

@app.get("/sse/updates")
async def sse_updates():
    """SSE endpoint - alternative to WebSocket for real-time updates"""
    async def event_stream():
        last_index = len(notifications)
        while True:
            await asyncio.sleep(1)
            # check for new notifications
            if len(notifications) > last_index:
                for notif in notifications[last_index:]:
                    yield f"data: {json.dumps(notif)}\n\n"
                last_index = len(notifications)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream"
    )


# --- REST Endpoints ---

@app.get("/notifications")
def get_notifications():
    """Get all notifications"""
    return notifications


@app.get("/", response_class=HTMLResponse)
def dashboard():
    """Serve the dashboard HTML page"""
    with open("static/dashboard.html", encoding="utf-8") as f:
        return f.read()
