from __future__ import annotations

import json
import os
import random
import re
import threading
import time
import uuid
from collections import OrderedDict
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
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


def non_negative_int_from_env(name: str, default: int) -> int:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default
    try:
        value = int(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} deve ser um número inteiro") from exc
    if value < 0:
        raise ValueError(f"{name} não pode ser negativo")
    return value


def bool_from_env(name: str, default: bool) -> bool:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default
    normalized = raw_value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} deve ser true ou false")


SYNC_ID = os.getenv("SYNC_ID", "sync-unknown")
MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")
MQTT_CONNECT_TIMEOUT = positive_float_from_env("MQTT_CONNECT_TIMEOUT", 60.0)
MQTT_OPERATION_TIMEOUT = positive_float_from_env("MQTT_OPERATION_TIMEOUT", 10.0)
QUEUE_WAIT_TIMEOUT = positive_float_from_env("QUEUE_WAIT_TIMEOUT", 180.0)
RESOURCE_FILE = Path(os.getenv("RESOURCE_FILE", "/shared/resource.log"))
STORE_EVENT_LOG = Path(
    os.getenv("STORE_EVENT_LOG", "/shared/store-events.jsonl")
)
STORE_REQUEST_TIMEOUT = positive_float_from_env(
    "STORE_REQUEST_TIMEOUT_SECONDS",
    5.0,
)
STORE_MAX_RETRIES = non_negative_int_from_env("STORE_MAX_RETRIES", 0)
STORE_READ_AFTER_WRITE = bool_from_env("STORE_READ_AFTER_WRITE", True)
STORE_TARGET = os.getenv("STORE_TARGET", "random")
STORE_IDS = ("store-1", "store-2", "store-3")
if STORE_TARGET not in {"random", "round-robin", *STORE_IDS}:
    raise ValueError(
        "STORE_TARGET deve ser random, round-robin, store-1, store-2 ou store-3"
    )
TOPIC = os.getenv("MQTT_TOPIC", "R/topic")
STORE_RESPONSE_TOPIC = f"store/response/{SYNC_ID}"
HEARTBEAT_TOPIC = os.getenv("STORE_HEARTBEAT_TOPIC", "store/heartbeat")
HEARTBEAT_CHECK_INTERVAL = positive_float_from_env(
    "STORE_HEARTBEAT_CHECK_INTERVAL", 2.0
)
HEARTBEAT_SUSPECT_AFTER = positive_float_from_env(
    "STORE_HEARTBEAT_SUSPECT_AFTER", 5.0
)
HEARTBEAT_DOWN_AFTER = positive_float_from_env(
    "STORE_HEARTBEAT_DOWN_AFTER", 10.0
)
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


class StoreResponse(TypedDict):
    request_id: str
    operation: Literal["read", "write"]
    event: Literal["R2", "W5"]
    key: str
    value: object
    version: int
    status: str
    source_store_id: str
    origin_sync_id: str
    timestamp: str


@dataclass(slots=True)
class PendingStoreResponse:
    event: threading.Event
    response: StoreResponse | None = None


class StoreOperationError(RuntimeError):
    def __init__(self, message: str, *, timed_out: bool) -> None:
        super().__init__(message)
        self.timed_out = timed_out


queue_condition = threading.Condition()
request_queue: list[SyncMessage] = []
seen_messages: OrderedDict[MessageKey, None] = OrderedDict()
mqtt_ready = threading.Event()
store_pending_lock = threading.Lock()
store_pending: dict[str, PendingStoreResponse] = {}
store_target_lock = threading.Lock()
store_target_counter = 0
store_event_lock = threading.Lock()
# RLock: store_status_report() chama store_state() mantendo o mesmo lock.
store_status_lock = threading.RLock()
store_last_seen: dict[str, float] = {}
store_status: dict[str, str] = {store_id: "UNKNOWN" for store_id in STORE_IDS}
heartbeat_monitor_stop = threading.Event()
_heartbeat_thread: threading.Thread | None = None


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


def write_store_event(event: str, **fields: object) -> None:
    record = {
        "timestamp": now_iso(),
        "node_id": SYNC_ID,
        "role": "SYNC",
        "request_id": fields.pop("request_id", ""),
        "event": event,
        "key": fields.pop("key", "R"),
        "value": fields.pop("value", None),
        "version": fields.pop("version", 0),
        "status": fields.pop("status", ""),
        "source": fields.pop("source", SYNC_ID),
        "target": fields.pop("target", ""),
        "error": fields.pop("error", ""),
        **fields,
    }
    line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
    with store_event_lock:
        STORE_EVENT_LOG.parent.mkdir(parents=True, exist_ok=True)
        with STORE_EVENT_LOG.open("a", encoding="utf-8") as output:
            output.write(f"{line}\n")
            output.flush()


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


def decode_store_response(payload: bytes) -> StoreResponse:
    try:
        raw: object = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("resposta Store não é um objeto JSON UTF-8 válido") from exc
    if not isinstance(raw, dict):
        raise ValueError("resposta Store deve ser um objeto JSON")
    fields = cast(dict[str, object], raw)
    request_id = fields.get("request_id")
    operation = fields.get("operation")
    event = fields.get("event")
    key = fields.get("key")
    version = fields.get("version")
    status_value = fields.get("status")
    source_store_id = fields.get("source_store_id")
    origin_sync_id = fields.get("origin_sync_id")
    timestamp = fields.get("timestamp")
    if not isinstance(request_id, str) or not request_id:
        raise ValueError("request_id inválido na resposta Store")
    if operation not in ("read", "write"):
        raise ValueError("operation inválida na resposta Store")
    if event not in ("R2", "W5"):
        raise ValueError("event inválido na resposta Store")
    if not isinstance(key, str) or not key:
        raise ValueError("key inválida na resposta Store")
    if isinstance(version, bool) or not isinstance(version, int) or version < 0:
        raise ValueError("version inválida na resposta Store")
    if not isinstance(status_value, str) or not status_value:
        raise ValueError("status inválido na resposta Store")
    if not isinstance(source_store_id, str) or not source_store_id:
        raise ValueError("source_store_id inválido na resposta Store")
    if not isinstance(origin_sync_id, str) or not origin_sync_id:
        raise ValueError("origin_sync_id inválido na resposta Store")
    if not isinstance(timestamp, str) or not timestamp:
        raise ValueError("timestamp inválido na resposta Store")
    return StoreResponse(
        request_id=request_id,
        operation=operation,
        event=event,
        key=key,
        value=fields.get("value"),
        version=version,
        status=status_value,
        source_store_id=source_store_id,
        origin_sync_id=origin_sync_id,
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


def record_heartbeat(store_id: str) -> None:
    if store_id not in STORE_IDS:
        return
    with store_status_lock:
        store_last_seen[store_id] = time.monotonic()
        if store_status.get(store_id) != "UP":
            log(f"Store {store_id} está UP (heartbeat recebido)")
        store_status[store_id] = "UP"


def store_state(store_id: str) -> str:
    with store_status_lock:
        return store_status.get(store_id, "UNKNOWN")


def store_status_report() -> dict[str, str]:
    with store_status_lock:
        return {store_id: store_state(store_id) for store_id in STORE_IDS}


def heartbeat_monitor() -> None:
    """Reclassifica Stores como SUSPECT/DOWN quando o PING silencia."""
    while not heartbeat_monitor_stop.wait(HEARTBEAT_CHECK_INTERVAL):
        now = time.monotonic()
        with store_status_lock:
            for store_id in STORE_IDS:
                seen = store_last_seen.get(store_id)
                if seen is None:
                    continue
                elapsed = now - seen
                previous = store_status.get(store_id, "UNKNOWN")
                if elapsed >= HEARTBEAT_DOWN_AFTER:
                    new_state = "DOWN"
                elif elapsed >= HEARTBEAT_SUSPECT_AFTER:
                    new_state = "SUSPECT"
                else:
                    new_state = "UP"
                if new_state != previous:
                    store_status[store_id] = new_state
                    log(
                        f"Store {store_id} {previous} -> {new_state} "
                        f"(sem heartbeat há {elapsed:.1f}s)"
                    )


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


def publish_store_message(topic: str, message: dict[str, object]) -> None:
    if not mqtt_ready.wait(timeout=MQTT_OPERATION_TIMEOUT):
        raise RuntimeError("cliente MQTT indisponível")
    payload = json.dumps(message, separators=(",", ":"), ensure_ascii=False)
    result = mqtt_client.publish(topic, payload, qos=1)
    if result.rc != MQTTErrorCode.MQTT_ERR_SUCCESS:
        raise RuntimeError(f"falha ao publicar no MQTT: {result.rc.name}")
    result.wait_for_publish(timeout=MQTT_OPERATION_TIMEOUT)
    if not result.is_published():
        raise TimeoutError("tempo limite excedido ao publicar requisição Store")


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

    result, _message_id = client.subscribe(
        [(TOPIC, 2), (STORE_RESPONSE_TOPIC, 1), (HEARTBEAT_TOPIC, 0)]
    )
    if result != MQTTErrorCode.MQTT_ERR_SUCCESS:
        mqtt_ready.clear()
        log(f"Falha ao assinar {TOPIC}: {result.name}")
        return

    mqtt_ready.set()
    log(
        f"Conectado ao Mosquitto em {MQTT_HOST}:{MQTT_PORT}; "
        f"tópicos={TOPIC},{STORE_RESPONSE_TOPIC},{HEARTBEAT_TOPIC}"
    )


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
    if mqtt_message.topic == HEARTBEAT_TOPIC:
        try:
            payload = json.loads(mqtt_message.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return
        if isinstance(payload, dict):
            store_id = payload.get("store_id")
            if isinstance(store_id, str):
                record_heartbeat(store_id)
        return

    if mqtt_message.topic == STORE_RESPONSE_TOPIC:
        try:
            response = decode_store_response(mqtt_message.payload)
        except ValueError as exc:
            log(f"Resposta Store inválida ignorada: {exc}")
            return
        with store_pending_lock:
            pending = store_pending.get(response["request_id"])
            if pending is not None:
                pending.response = response
                pending.event.set()
        write_store_event(
            response["event"],
            request_id=response["request_id"],
            value=response["value"],
            version=response["version"],
            status=response["status"],
            source=response["source_store_id"],
            target=SYNC_ID,
        )
        return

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
if MQTT_USERNAME:
    mqtt_client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD or None)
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

    global _heartbeat_thread
    if _heartbeat_thread is None or not _heartbeat_thread.is_alive():
        heartbeat_monitor_stop.clear()
        _heartbeat_thread = threading.Thread(
            target=heartbeat_monitor,
            name=f"{SYNC_ID}-heartbeat-monitor",
            daemon=True,
        )
        _heartbeat_thread.start()


def stop_mqtt() -> None:
    mqtt_ready.clear()
    heartbeat_monitor_stop.set()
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
    with store_pending_lock:
        pending_count = len(store_pending)
    return {
        "status": "ok",
        "sync_id": SYNC_ID,
        "queue": queue_ids(),
        "store_pending": pending_count,
        "store_status": store_status_report(),
    }


def next_store_target() -> str:
    global store_target_counter
    if STORE_TARGET in STORE_IDS:
        return STORE_TARGET
    with store_status_lock:
        down = {s for s in STORE_IDS if store_status.get(s) == "DOWN"}
    # Sem ninguém DOWN preserva a tupla original (comportamento e testes).
    available = STORE_IDS if not down else tuple(
        s for s in STORE_IDS if s not in down
    )
    if not available:
        available = STORE_IDS
    if STORE_TARGET == "random":
        return random.choice(available)
    match = re.search(r"(\d+)$", SYNC_ID)
    offset = (int(match.group(1)) - 1) if match else 0
    with store_target_lock:
        target = available[(offset + store_target_counter) % len(available)]
        store_target_counter += 1
    return target


def wait_for_store_response(
    request_id: str,
    topic: str,
    message: dict[str, object],
) -> StoreResponse | None:
    pending = PendingStoreResponse(event=threading.Event())
    with store_pending_lock:
        store_pending[request_id] = pending
    try:
        publish_store_message(topic, message)
        if not pending.event.wait(timeout=STORE_REQUEST_TIMEOUT):
            return None
        return pending.response
    finally:
        with store_pending_lock:
            store_pending.pop(request_id, None)


def write_to_store(
    *,
    request_id: str,
    client_id: str,
    target_store_id: str,
) -> StoreResponse:
    value: dict[str, object] = {
        "sync_id": SYNC_ID,
        "client_id": client_id,
        "request_id": request_id,
        "committed_at": now_iso(),
    }
    started = time.monotonic()
    last_status = "timeout"
    for attempt in range(STORE_MAX_RETRIES + 1):
        message: dict[str, object] = {
            "request_id": request_id,
            "operation": "write",
            "key": "R",
            "value": value,
            "version": 0,
            "origin_sync_id": SYNC_ID,
            "target_store_id": target_store_id,
            "timestamp": now_iso(),
            "attempt": attempt + 1,
        }
        write_store_event(
            "W1",
            request_id=request_id,
            value=value,
            status="sent",
            source=SYNC_ID,
            target=target_store_id,
            attempt=attempt + 1,
        )
        try:
            response = wait_for_store_response(
                request_id,
                f"store/request/{target_store_id}",
                message,
            )
        except (RuntimeError, TimeoutError) as exc:
            last_status = str(exc)
            response = None
        if response is not None and response["event"] == "W5":
            last_status = response["status"]
            if response["status"] == "success":
                duration_ms = round((time.monotonic() - started) * 1000, 3)
                log(
                    f"W5 success request={request_id} target={target_store_id} "
                    f"version={response['version']} duration_ms={duration_ms}"
                )
                return response
            log(
                f"W5 {response['status']} request={request_id} "
                f"target={target_store_id}"
            )
        else:
            write_store_event(
                "timeout",
                request_id=request_id,
                value=value,
                status="timeout",
                source=SYNC_ID,
                target=target_store_id,
                error="W5 não recebido dentro do prazo",
                attempt=attempt + 1,
                duration_ms=round((time.monotonic() - started) * 1000, 3),
            )
        if attempt < STORE_MAX_RETRIES:
            log(
                f"Repetindo W1 idempotente request={request_id} "
                f"tentativa={attempt + 2}"
            )
    raise StoreOperationError(
        f"Store não confirmou request={request_id}; último status={last_status}",
        timed_out=True,
    )


def read_from_store(
    *,
    target_store_id: str,
    request_id: str | None = None,
) -> StoreResponse:
    if target_store_id not in STORE_IDS:
        raise ValueError(f"Store desconhecido: {target_store_id}")
    read_id = request_id or f"{SYNC_ID}:read:{uuid.uuid4()}"
    message: dict[str, object] = {
        "request_id": read_id,
        "operation": "read",
        "key": "R",
        "value": None,
        "version": 0,
        "origin_sync_id": SYNC_ID,
        "target_store_id": target_store_id,
        "timestamp": now_iso(),
    }
    write_store_event(
        "R1",
        request_id=read_id,
        status="sent",
        source=SYNC_ID,
        target=target_store_id,
    )
    try:
        response = wait_for_store_response(
            read_id,
            f"store/request/{target_store_id}",
            message,
        )
    except (RuntimeError, TimeoutError) as exc:
        raise StoreOperationError(str(exc), timed_out=True) from exc
    if response is None or response["event"] != "R2":
        write_store_event(
            "timeout",
            request_id=read_id,
            status="timeout",
            source=SYNC_ID,
            target=target_store_id,
            error="R2 não recebido dentro do prazo",
        )
        raise StoreOperationError(
            f"Store {target_store_id} não respondeu R2",
            timed_out=True,
        )
    return response


@app.get("/store/read/{target_store_id}")
def read_store_endpoint(target_store_id: str) -> dict[str, object]:
    try:
        response = read_from_store(target_store_id=target_store_id)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        ) from exc
    except StoreOperationError as exc:
        raise HTTPException(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            detail=str(exc),
        ) from exc
    return dict(response)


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
def request_access(request: ClientRequest) -> dict[str, object]:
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

    operation_error: OSError | StoreOperationError | None = None
    release_error: RuntimeError | TimeoutError | None = None
    store_response: StoreResponse | None = None
    read_response: StoreResponse | None = None
    store_request_id = f"{SYNC_ID}:{request.request_id}"
    target_store_id = next_store_target()

    try:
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
        try:
            store_response = write_to_store(
                request_id=store_request_id,
                client_id=request.client_id,
                target_store_id=target_store_id,
            )
            if STORE_READ_AFTER_WRITE:
                read_response = read_from_store(
                    target_store_id=target_store_id,
                    request_id=f"{store_request_id}:read",
                )
        finally:
            write_resource_line(exit_line)
            log(
                f"SAINDO DA SEÇÃO CRÍTICA request={request.request_id}",
                Color.RED + Color.BOLD,
            )
    except (OSError, StoreOperationError) as exc:
        operation_error = exc
        log(f"Falha ao acessar o recurso request={request.request_id}: {exc}")
    finally:
        try:
            publish_message(release_message)
        except (RuntimeError, TimeoutError) as exc:
            release_error = exc
            log(f"Falha ao liberar request={request.request_id}: {exc}")
        write_store_event(
            "SYNC_RELEASE",
            request_id=store_request_id,
            status="success" if release_error is None else "failed",
            source=SYNC_ID,
            target=TOPIC,
            error=str(release_error) if release_error is not None else "",
        )

    if operation_error is not None:
        http_status = (
            status.HTTP_504_GATEWAY_TIMEOUT
            if isinstance(operation_error, StoreOperationError)
            and operation_error.timed_out
            else status.HTTP_500_INTERNAL_SERVER_ERROR
        )
        raise HTTPException(
            status_code=http_status,
            detail=str(operation_error),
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
        "store_request_id": store_request_id,
        "store_target": target_store_id,
        "store_version": (
            store_response["version"] if store_response is not None else 0
        ),
        "read_version": (
            read_response["version"] if read_response is not None else None
        ),
    }
