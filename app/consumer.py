"""
Serviço de Processamento de Notificações
Monitora a fila do RabbitMQ e processa mensagens recebidas.
"""

import os
import json
import pika
import time

# ==========================
# Configuração do RabbitMQ
# ==========================
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5672))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "guest")
QUEUE_NAME = os.getenv("RABBITMQ_QUEUE", "fila_notificacoes")


# ==========================
# Funções auxiliares
# ==========================
def abrir_conexao_rabbitmq():
    """
    Abre conexão com o RabbitMQ e retorna (connection, channel).
    """
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    # Garante que a fila existe e é durável
    channel.queue_declare(queue=QUEUE_NAME, durable=True)

    return connection, channel


def tratar_notificacao(ch, method, properties, body):
    """
    Trata a notificação recebida da fila.
    """
    try:
        notif_str = body.decode("utf-8")
        notif_dict = json.loads(notif_str)

        print("\n" + "=" * 60)
        print("🔔 NOVA NOTIFICAÇÃO RECEBIDA!")
        print("=" * 60)
        print(f"👤 Remetente: {notif_dict.get('remetente', 'Desconhecido')}")
        print(f"📬 Mensagem: {notif_dict.get('mensagem', '(sem conteúdo)')}")
        print("=" * 60 + "\n")

        # Confirma o processamento
        ch.basic_ack(delivery_tag=method.delivery_tag)

    except Exception as e:
        print(f"⚠️ Erro ao processar notificação: {str(e)}")
        # Nega o processamento e devolve a mensagem à fila
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)


# ==========================
# Serviço principal
# ==========================
def iniciar_servico():
    """
    Inicia o serviço de processamento de notificações.
    """
    print("🚀 Iniciando Serviço de Processamento...")
    print(f"📡 Conectando ao RabbitMQ em {RABBITMQ_HOST}:{RABBITMQ_PORT}")
    print(f"🎯 Fila monitorada: {QUEUE_NAME}")

    time.sleep(3)  # pequena espera para o RabbitMQ inicializar (em container, por ex.)

    try:
        connection, channel = abrir_conexao_rabbitmq()

        channel.basic_qos(prefetch_count=1)

        channel.basic_consume(
            queue=QUEUE_NAME,
            on_message_callback=tratar_notificacao,
            auto_ack=False
        )

        print("\n✅ Serviço pronto!")
        print(f"🎧 Aguardando mensagens na fila '{QUEUE_NAME}'...")
        print("💡 Pressione CTRL+C para interromper\n")

        channel.start_consuming()

    except KeyboardInterrupt:
        print("\n⏹️ Serviço interrompido pelo usuário.")
    except Exception as e:
        print(f"❌ Erro: {str(e)}")
        print("🔄 Tentando reconectar em 5 segundos...")
        time.sleep(5)
        iniciar_servico()  # tenta novamente


# ==========================
# Execução principal
# ==========================
if __name__ == "__main__":
    iniciar_servico()
