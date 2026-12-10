import os
import time
from datetime import datetime
from threading import Lock

import pika
from flask import Flask, jsonify, redirect, render_template, request

app = Flask(__name__)
received_messages = []
messages_lock = Lock()

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "admin")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "admin123")
QUEUE_NAME = os.getenv("QUEUE_NAME", "notificacoes")


def connect_rabbitmq():
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=5672,
        credentials=credentials,
        heartbeat=60,
        blocked_connection_timeout=30,
    )
    for attempt in range(1, 16):
        try:
            return pika.BlockingConnection(parameters)
        except pika.exceptions.AMQPConnectionError:
            print(f"Aguardando RabbitMQ... tentativa {attempt}/15", flush=True)
            time.sleep(2)
    raise RuntimeError("Não foi possível conectar ao RabbitMQ.")


@app.get("/")
def home():
    return redirect("/enviar")


@app.get("/enviar")
def enviar_page():
    return render_template("enviar.html")


@app.get("/recebidas")
def recebidas_page():
    return render_template("recebidas.html")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/api/send")
def send_message():
    data = request.get_json(silent=True) or {}
    message = str(data.get("message", "")).strip()
    if not message:
        return jsonify({"ok": False, "error": "Digite uma mensagem."}), 400

    connection = connect_rabbitmq()
    try:
        channel = connection.channel()
        channel.queue_declare(queue=QUEUE_NAME, durable=True)
        channel.basic_publish(
            exchange="",
            routing_key=QUEUE_NAME,
            body=message.encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type="text/plain",
                content_encoding="utf-8",
            ),
        )
    finally:
        connection.close()

    return jsonify({"ok": True, "message": "Mensagem enviada ao RabbitMQ."})


@app.post("/api/received")
def receive_processed_message():
    data = request.get_json(silent=True) or {}
    message = str(data.get("message", "")).strip()
    if not message:
        return jsonify({"ok": False, "error": "Mensagem vazia."}), 400

    item = {
        "message": message,
        "received_at": datetime.now().strftime("%d/%m/%Y %H:%M:%S"),
    }
    with messages_lock:
        received_messages.insert(0, item)
        del received_messages[100:]
    return jsonify({"ok": True})


@app.get("/api/messages")
def list_messages():
    with messages_lock:
        return jsonify(received_messages)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
