# Distribuidor de Notificações - FastAPI + RabbitMQ

Sistema de distribuição e processamento de notificações usando FastAPI e RabbitMQ.

## 🚀 Quickstart

1. **Inicie a infraestrutura:**
   ```bash
   docker-compose up --build
   ```

2. **Acesse os serviços:**
   - Servidor: http://localhost:8000
   - Docs: http://localhost:8000/docs
   - RabbitMQ: http://localhost:15672 (guest/guest)

3. **Distribua uma notificação:**
   ```bash
   curl -X POST "http://localhost:8000/distribuir" \
        -H "Content-Type: application/json" \
        -d '{"remetente": "Sistema", "mensagem": "Teste!"}'
   ```

4. **Monitore o serviço:**
   ```bash
   docker logs -f rabbitmq-consumer
   ```

## 📁 Projeto

```
.
├── app/
│   ├── main.py          # Servidor de distribuição
│   └── consumer.py      # Serviço de processamento
├── docker-compose.yml   # Orquestração
├── Dockerfile           # Container
└── requirements.txt     # Dependências
```

## ⏹️ Parar

```bash
docker-compose down
```


