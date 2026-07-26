from __future__ import annotations

import json
import os
import random
import threading
import time
from collections import OrderedDict
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Literal, TypedDict, cast

from fastapi import FastAPI, HTTPException, status
from paho.mqtt.client import Client, ConnectFlags, DisconnectFlags, MQTTMessage
from paho.mqtt.enums import CallbackAPIVersion, MQTTErrorCode
from paho.mqtt.properties import Properties
from paho.mqtt.reasoncodes import ReasonCode
from pydantic import BaseModel, Field, StringConstraints


def positive_float_from_env(name: str, default: float) -> float:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default

    try:
        value = float(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} deve ser um número") from exc

    if value <= 0:
        raise ValueError(f"{name} deve ser maior que zero")
    return value


SYNC_ID = os.getenv("SYNC_ID", "sync-unknown")
MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_CONNECT_TIMEOUT = positive_float_from_env("MQTT_CONNECT_TIMEOUT", 60.0)
MQTT_OPERATION_TIMEOUT = positive_float_from_env("MQTT_OPERATION_TIMEOUT", 10.0)
QUEUE_WAIT_TIMEOUT = positive_float_from_env("QUEUE_WAIT_TIMEOUT", 180.0)
RESOURCE_FILE = Path(os.getenv("RESOURCE_FILE", "/shared/resource.log"))
TOPIC = os.getenv("MQTT_TOPIC", "R/topic")
SEEN_MESSAGES_LIMIT = 10_000


class Color:
    RESET = "\033[0m"
    BOLD = "\033[1m"
    GREEN = "\033[32m"
    RED = "\033[31m"


MessageType = Literal["ACQUIRE", "RELEASE"]
MessageKey = tuple[MessageType, str, str]
RequestKey = tuple[str, str]
NonEmptyString = Annotated[
    str,
    StringConstraints(strip_whitespace=True, min_length=1, max_length=128),
]


class SyncMessage(TypedDict):
    type: MessageType
    sync_id: str
    client_id: str
    request_id: str
    timestamp: int


class ClientRequest(BaseModel):
    client_id: NonEmptyString
    request_id: NonEmptyString
    timestamp: Annotated[int, Field(gt=0)]


queue_condition = threading.Condition()
request_queue: list[SyncMessage] = []
seen_messages: OrderedDict[MessageKey, None] = OrderedDict()
mqtt_ready = threading.Event()


def now_iso() -> str:
    return datetime.now(UTC).isoformat()


def log(message: str, color: str | None = None) -> None:
    line = f"[{now_iso()}] [{SYNC_ID}] {message}"
    if color:
        line = f"{color}{line}{Color.RESET}"
    print(line, flush=True)


def write_resource_line(line: str) -> None:
    with RESOURCE_FILE.open("a", encoding="utf-8") as resource:
        resource.write(f"{line}\n")
        resource.flush()


def message_key(message: SyncMessage) -> MessageKey:
    return message["type"], message["sync_id"], message["request_id"]


def request_key(message: SyncMessage) -> RequestKey:
    return message["sync_id"], message["request_id"]


def decode_message(payload: bytes) -> SyncMessage:
    try:
        raw_message: object = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("payload não é um objeto JSON UTF-8 válido") from exc

    if not isinstance(raw_message, dict):
        raise ValueError("a mensagem MQTT deve ser um objeto JSON")

    fields = cast(dict[str, object], raw_message)
    message_type = fields.get("type")
    sync_id = fields.get("sync_id")
    client_id = fields.get("client_id")
    request_id = fields.get("request_id")
    timestamp = fields.get("timestamp")

    if message_type not in ("ACQUIRE", "RELEASE"):
        raise ValueError("campo 'type' inválido")
    if not isinstance(sync_id, str) or not sync_id.strip():
        raise ValueError("campo 'sync_id' inválido")
    if not isinstance(client_id, str) or not client_id.strip():
        raise ValueError("campo 'client_id' inválido")
    if not isinstance(request_id, str) or not request_id.strip():
        raise ValueError("campo 'request_id' inválido")
    if isinstance(timestamp, bool) or not isinstance(timestamp, int) or timestamp <= 0:
        raise ValueError("campo 'timestamp' inválido")

    return SyncMessage(
        type=message_type,
        sync_id=sync_id,
        client_id=client_id,
        request_id=request_id,
        timestamp=timestamp,
    )


def remember_message(key: MessageKey) -> bool:
    if key in seen_messages:
        return False

    seen_messages[key] = None
    if len(seen_messages) > SEEN_MESSAGES_LIMIT:
        seen_messages.popitem(last=False)
    return True


def queue_ids() -> list[str]:
    with queue_condition:
        return [f"{item['sync_id']}/{item['request_id']}" for item in request_queue]


def publish_message(message: SyncMessage) -> None:
    if not mqtt_ready.wait(timeout=MQTT_OPERATION_TIMEOUT):
        raise RuntimeError("cliente MQTT indisponível")

    payload = json.dumps(message, separators=(",", ":"), ensure_ascii=False)
    result = mqtt_client.publish(TOPIC, payload, qos=2)

    if result.rc != MQTTErrorCode.MQTT_ERR_SUCCESS:
        raise RuntimeError(f"falha ao publicar no MQTT: {result.rc.name}")

    result.wait_for_publish(timeout=MQTT_OPERATION_TIMEOUT)
    if not result.is_published():
        raise TimeoutError("tempo limite excedido ao publicar no MQTT")

    log(
        f"PUB {message['type']} request={message['request_id']} "
        f"client={message['client_id']}"
    )


def on_connect(
    client: Client,
    _userdata: object,
    _flags: ConnectFlags,
    reason_code: ReasonCode,
    _properties: Properties | None,
) -> None:
    if reason_code.is_failure:
        mqtt_ready.clear()
        log(f"Conexão MQTT recusada: {reason_code}")
        return

    result, _message_id = client.subscribe(TOPIC, qos=2)
    if result != MQTTErrorCode.MQTT_ERR_SUCCESS:
        mqtt_ready.clear()
        log(f"Falha ao assinar {TOPIC}: {result.name}")
        return

    mqtt_ready.set()
    log(f"Conectado ao Mosquitto em {MQTT_HOST}:{MQTT_PORT}; tópico={TOPIC}")


def on_disconnect(
    _client: Client,
    _userdata: object,
    _flags: DisconnectFlags,
    reason_code: ReasonCode,
    _properties: Properties | None,
) -> None:
    mqtt_ready.clear()
    with queue_condition:
        queue_condition.notify_all()

    if reason_code.is_failure:
        log(f"Conexão MQTT perdida: {reason_code}")


def on_message(_client: Client, _userdata: object, mqtt_message: MQTTMessage) -> None:
    try:
        message = decode_message(mqtt_message.payload)
    except ValueError as exc:
        log(f"Mensagem inválida ignorada: {exc}")
        return

    key = message_key(message)
    item_key = request_key(message)

    with queue_condition:
        if not remember_message(key):
            return

        if message["type"] == "ACQUIRE":
            if not any(request_key(item) == item_key for item in request_queue):
                request_queue.append(message)
                log(
                    f"RECV ACQUIRE de {message['sync_id']} "
                    f"request={message['request_id']}. Fila={queue_ids()}"
                )
        else:
            previous_size = len(request_queue)
            request_queue[:] = [
                item for item in request_queue if request_key(item) != item_key
            ]
            if len(request_queue) != previous_size:
                log(
                    f"RECV RELEASE de {message['sync_id']} "
                    f"request={message['request_id']}. Fila={queue_ids()}"
                )

        queue_condition.notify_all()


mqtt_client = Client(
    callback_api_version=CallbackAPIVersion.VERSION2,
    client_id=f"{SYNC_ID}-mqtt-client",
)
mqtt_client.on_connect = on_connect
mqtt_client.on_disconnect = on_disconnect
mqtt_client.on_message = on_message


def start_mqtt() -> None:
    log("Iniciando nó do Cluster Sync")
    mqtt_ready.clear()
    deadline = time.monotonic() + MQTT_CONNECT_TIMEOUT

    while True:
        try:
            result = mqtt_client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            if result != MQTTErrorCode.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"connect retornou {result.name}")
            break
        except (OSError, RuntimeError) as exc:
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    f"Mosquitto indisponível após {MQTT_CONNECT_TIMEOUT:.0f}s"
                ) from exc
            log(f"Aguardando Mosquitto ficar disponível: {exc}")
            time.sleep(1)

    mqtt_client.loop_start()
    if not mqtt_ready.wait(timeout=MQTT_OPERATION_TIMEOUT):
        mqtt_client.loop_stop()
        mqtt_client.disconnect()
        raise RuntimeError("não foi possível conectar e assinar o tópico MQTT")


def stop_mqtt() -> None:
    mqtt_ready.clear()
    mqtt_client.disconnect()
    mqtt_client.loop_stop()


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncGenerator[None, None]:
    start_mqtt()
    try:
        yield
    finally:
        stop_mqtt()


app = FastAPI(title=f"Cluster Sync Node {SYNC_ID}", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, object]:
    if not mqtt_ready.is_set():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="cliente MQTT indisponível",
        )
    return {"status": "ok", "sync_id": SYNC_ID, "queue": queue_ids()}


def release_message_for(request: ClientRequest) -> SyncMessage:
    return SyncMessage(
        type="RELEASE",
        sync_id=SYNC_ID,
        client_id=request.client_id,
        request_id=request.request_id,
        timestamp=request.timestamp,
    )


def wait_until_queue_head(item_key: RequestKey) -> bool:
    deadline = time.monotonic() + QUEUE_WAIT_TIMEOUT

    with queue_condition:
        while not request_queue or request_key(request_queue[0]) != item_key:
            if not mqtt_ready.is_set():
                return False

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            queue_condition.wait(timeout=min(remaining, 0.5))

    return True


@app.post("/request")
def request_access(request: ClientRequest) -> dict[str, str]:
    acquire_message = SyncMessage(
        type="ACQUIRE",
        sync_id=SYNC_ID,
        client_id=request.client_id,
        request_id=request.request_id,
        timestamp=request.timestamp,
    )
    release_message = release_message_for(request)
    item_key = request_key(acquire_message)

    log(f"Pedido recebido do cliente {request.client_id}: {request.request_id}")

    try:
        publish_message(acquire_message)
    except (RuntimeError, TimeoutError) as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=str(exc),
        ) from exc

    if not wait_until_queue_head(item_key):
        try:
            publish_message(release_message)
        except (RuntimeError, TimeoutError) as exc:
            log(f"Falha ao cancelar request={request.request_id}: {exc}")

        http_status = (
            status.HTTP_504_GATEWAY_TIMEOUT
            if mqtt_ready.is_set()
            else status.HTTP_503_SERVICE_UNAVAILABLE
        )
        raise HTTPException(
            status_code=http_status,
            detail="não foi possível obter acesso ao recurso dentro do prazo",
        )

    operation_error: OSError | None = None
    release_error: RuntimeError | TimeoutError | None = None

    try:
        critical_time = random.uniform(0.2, 1.0)
        enter_line = (
            f"ENTER sync={SYNC_ID} client={request.client_id} "
            f"request={request.request_id} time={now_iso()}"
        )
        exit_line = (
            f"EXIT sync={SYNC_ID} client={request.client_id} "
            f"request={request.request_id} time={now_iso()}"
        )

        log(
            f"ENTRANDO NA SEÇÃO CRÍTICA request={request.request_id}",
            Color.GREEN + Color.BOLD,
        )
        write_resource_line(enter_line)
        time.sleep(critical_time)
        write_resource_line(exit_line)
        log(
            f"SAINDO DA SEÇÃO CRÍTICA request={request.request_id}",
            Color.RED + Color.BOLD,
        )
    except OSError as exc:
        operation_error = exc
        log(f"Falha ao acessar o recurso request={request.request_id}: {exc}")
    finally:
        try:
            publish_message(release_message)
        except (RuntimeError, TimeoutError) as exc:
            release_error = exc
            log(f"Falha ao liberar request={request.request_id}: {exc}")

    if operation_error is not None:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="falha ao gravar no recurso compartilhado",
        ) from operation_error
    if release_error is not None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="operação concluída, mas a liberação MQTT falhou",
        ) from release_error

    return {
        "status": "COMMITTED",
        "sync_id": SYNC_ID,
        "client_id": request.client_id,
        "request_id": request.request_id,
    }
