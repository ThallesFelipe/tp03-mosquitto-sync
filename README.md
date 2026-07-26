# TP02 — Sincronização distribuída com MQTT

Este projeto demonstra exclusão mútua sobre um recurso compartilhado entre cinco nós
Sync. Cada cliente envia pedidos ao seu nó por HTTP; os nós publicam mensagens
`ACQUIRE` e `RELEASE` em um tópico MQTT com QoS 2 e mantêm a mesma fila FIFO.
Somente o pedido no início da fila entra na seção crítica.

## Componentes

- `mosquitto`: broker MQTT usado para ordenar e distribuir as mensagens.
- `sync1` a `sync5`: APIs FastAPI responsáveis pela coordenação.
- `client1` a `client5`: geradores de 10 a 50 pedidos por execução.
- `shared/resource.log`: registro produzido pela seção crítica.
- `scripts/validate_log.py`: valida formato, pareamento e ausência de sobreposição.

## Executar

Requer Docker com o plugin Compose.

```powershell
Clear-Content shared/resource.log
docker compose up --build -d
docker compose wait client1 client2 client3 client4 client5
python scripts/validate_log.py
docker compose down
```

O validador retorna código `0` quando o log é válido, `1` quando encontra uma
violação e `2` quando não consegue ler o arquivo. Uma execução interrompida entre
`ENTER` e `EXIT` é corretamente tratada como falha.

As APIs ficam disponíveis apenas no host local, nas portas `8001` a `8005`. O
Mosquitto fica em `127.0.0.1:1883`. Dentro da rede Docker, os serviços comunicam-se
pelos respectivos nomes.

## Verificações de qualidade

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-dev.txt
python -m unittest discover -s tests -v
ruff check .
pyright
```

## Variáveis principais

| Variável | Padrão | Uso |
| --- | --- | --- |
| `SYNC_ID` | `sync-unknown` | Identidade do nó Sync |
| `MQTT_HOST` | `mosquitto` | Host do broker |
| `MQTT_PORT` | `1883` | Porta do broker |
| `MQTT_TOPIC` | `R/topic` | Tópico de coordenação |
| `RESOURCE_FILE` | `/shared/resource.log` | Recurso compartilhado |
| `QUEUE_WAIT_TIMEOUT` | `180` | Limite de espera pela seção crítica |
| `CLIENT_ID` | `client-unknown` | Identidade do cliente |
| `SYNC_URL` | `http://sync1:8000/request` | Endpoint do nó Sync |
| `MIN_REQUESTS` | `10` | Mínimo de pedidos do cliente |
| `MAX_REQUESTS` | `50` | Máximo de pedidos do cliente |

## Limites do modelo

A ordenação depende de um único broker Mosquitto. O projeto trata reconexões e
falhas de publicação, mas não implementa consenso nem recuperação de um nó que
falhe permanentemente enquanto possui a seção crítica. Essa tolerância exigiria
um protocolo distribuído com leases ou consenso, fora do escopo deste exercício.
