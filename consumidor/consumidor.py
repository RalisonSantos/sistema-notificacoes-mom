import os
import time
import pika
import requests

HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
USER = os.getenv("RABBITMQ_USER", "admin")
PASSWORD = os.getenv("RABBITMQ_PASS", "admin123")
QUEUE = os.getenv("QUEUE_NAME", "notificacoes")
PAINEL_URL = os.getenv("PAINEL_URL", "http://painel:5000")

def conectar():
    credentials = pika.PlainCredentials(USER, PASSWORD)
    parameters = pika.ConnectionParameters(
        host=HOST, port=5672, credentials=credentials,
        heartbeat=60, blocked_connection_timeout=30
    )
    for attempt in range(1, 16):
        try:
            return pika.BlockingConnection(parameters)
        except pika.exceptions.AMQPConnectionError:
            print(f"Aguardando RabbitMQ... tentativa {attempt}/15", flush=True)
            time.sleep(2)
    raise SystemExit("Não foi possível conectar ao RabbitMQ.")

def processar_mensagem(channel, method, properties, body):
    message = body.decode("utf-8")
    print("\\n[CONSUMIDOR] Mensagem recebida!", flush=True)
    print(f"Conteúdo: {message}", flush=True)
    try:
        response = requests.post(
            f"{PAINEL_URL}/api/received",
            json={"message": message},
            timeout=5
        )
        response.raise_for_status()
        print("[CONSUMIDOR] Mensagem registrada na tela de recebidas.", flush=True)
        print("Processamento concluído.\\n", flush=True)
        channel.basic_ack(delivery_tag=method.delivery_tag)
    except requests.RequestException as error:
        print(f"[CONSUMIDOR] Erro ao atualizar a tela: {error}", flush=True)
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

def main():
    connection = conectar()
    channel = connection.channel()
    channel.queue_declare(queue=QUEUE, durable=True)
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=QUEUE, on_message_callback=processar_mensagem, auto_ack=False)
    print(f"[CONSUMIDOR] Aguardando mensagens na fila '{QUEUE}'...", flush=True)
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        channel.stop_consuming()
    finally:
        if connection.is_open:
            connection.close()

if __name__ == "__main__":
    main()
