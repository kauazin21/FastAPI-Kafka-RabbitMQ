"""
Servidor FastAPI - Distribuidor de Notificações
Gerencia requisições HTTP e distribui notificações via RabbitMQ
"""
import os
import json
import pika
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

# Configurações do RabbitMQ
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", 5672))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "guest")
QUEUE_NAME = "fila_notificacoes"

# Cria a aplicação
app = FastAPI(title="Distribuidor de Notificações", version="1.0.0")


# Schema para validação de notificações
class Notificacao(BaseModel):
    remetente: str
    mensagem: str


def abrir_conexao_rabbitmq():
    """
    Abre conexão com o RabbitMQ
    Retorna o canal de comunicação
    """
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials
    )
    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()
    
    # Cria a fila se não existir
    channel.queue_declare(queue=QUEUE_NAME, durable=True)
    
    return connection, channel


@app.get("/")
def info_servidor():
    """Info do servidor"""
    return {"status": "servidor ativo", "versao": "1.0.0"}


@app.post("/distribuir")
def distribuir_notificacao(notificacao: Notificacao):
    """
    Distribui uma notificação na fila
    
    Recebe: JSON com 'remetente' e 'mensagem'
    Exemplo: {"remetente": "Clara", "mensagem": "Novo evento!"}
    
    Retorna confirmação
    """
    try:
        connection, channel = abrir_conexao_rabbitmq()
        
        # Converte para JSON
        notif_json = json.dumps({
            "remetente": notificacao.remetente,
            "mensagem": notificacao.mensagem
        })
        
        # Envia para a fila
        channel.basic_publish(
            exchange='',
            routing_key=QUEUE_NAME,
            body=notif_json,
            properties=pika.BasicProperties(
                delivery_mode=2,
            )
        )
        
        connection.close()
        
        return {
            "resultado": "ok",
            "descricao": "Notificação distribuída!",
            "info": {
                "remetente": notificacao.remetente,
                "mensagem": notificacao.mensagem
            }
        }
        
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Erro na distribuição: {str(e)}"
        )


@app.get("/status")
def status_servidor():
    """
    Verifica o status do servidor e RabbitMQ
    """
    try:
        connection, channel = abrir_conexao_rabbitmq()
        connection.close()
        return {"status": "ativo", "rabbitmq": "funcionando"}
    except Exception as e:
        return {"status": "erro", "detalhes": str(e)}
