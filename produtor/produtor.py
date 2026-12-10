import os
import sys
import time
import pika

HOST = os.getenv("RABBITMQ_HOST", "localhost")
USER = os.getenv("RABBITMQ_USER", "admin")
PASSWORD = os.getenv("RABBITMQ_PASS", "admin123")
QUEUE = os.getenv("QUEUE_NAME", "notificacoes")

def conectar():
    credentials = pika.PlainCredentials(USER, PASSWORD)
    parameters = pika.ConnectionParameters(host=HOST, port=5672, credentials=credentials)
    for attempt in range(1, 16):
        try:
            return pika.BlockingConnection(parameters)
        except pika.exceptions.AMQPConnectionError:
            print(f"Aguardando RabbitMQ... tentativa {attempt}/15")
            time.sleep(2)
    raise SystemExit("Não foi possível conectar ao RabbitMQ.")

def main():
    message = " ".join(sys.argv[1:]).strip()
    if not message:
        message = input("Digite a mensagem: ").strip()
    if not message:
        raise SystemExit("A mensagem não pode ficar vazia.")
    connection = conectar()
    try:
        channel = connection.channel()
        channel.queue_declare(queue=QUEUE, durable=True)
        channel.basic_publish(
            exchange="", routing_key=QUEUE, body=message.encode("utf-8"),
            properties=pika.BasicProperties(delivery_mode=2, content_type="text/plain")
        )
        print(f"[PRODUTOR] Mensagem enviada: {message}")
    finally:
        connection.close()

if __name__ == "__main__":
    main()
