from __future__ import annotations

import json
import os
import threading
import time
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, NoReturn, cast

from paho.mqtt.client import (
    Client,
    ConnectFlags,
    DisconnectFlags,
    MQTTMessage,
)
from paho.mqtt.enums import CallbackAPIVersion, MQTTErrorCode
from paho.mqtt.properties import Properties
from paho.mqtt.reasoncodes import ReasonCode

Role = Literal["PRIMARY", "BACKUP"]
FaultMode = Literal["none", "crash", "omit_receive", "omit_send"]
Message = dict[str, object]
Publisher = Callable[[str, Message], None]
CrashHandler = Callable[[], NoReturn]

PRIMARY_ID = "store-1"
BACKUP_IDS = ("store-2", "store-3")
VALID_STORE_IDS = (PRIMARY_ID, *BACKUP_IDS)
HEARTBEAT_TOPIC = os.getenv("STORE_HEARTBEAT_TOPIC", "store/heartbeat")


def now_iso() -> str:
    return datetime.now(UTC).isoformat()


def positive_float(value: str, name: str) -> float:
    try:
        result = float(value)
    except ValueError as exc:
        raise ValueError(f"{name} deve ser um número") from exc
    if result <= 0:
        raise ValueError(f"{name} deve ser maior que zero")
    return result


def non_negative_int(value: str, name: str) -> int:
    try:
        result = int(value)
    except ValueError as exc:
        raise ValueError(f"{name} deve ser um inteiro") from exc
    if result < 0:
        raise ValueError(f"{name} não pode ser negativo")
    return result


def env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    normalized = raw.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} deve ser true ou false")


def request_topic(store_id: str) -> str:
    return f"store/request/{store_id}"


def replication_topic(store_id: str) -> str:
    return f"store/replication/{store_id}"


def ack_topic(store_id: str) -> str:
    return f"store/ack/{store_id}"


def response_topic(sync_id: str) -> str:
    return f"store/response/{sync_id}"


def required_string(message: Mapping[str, object], field_name: str) -> str:
    value = message.get(field_name)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"campo '{field_name}' inválido")
    return value.strip()


def optional_int(message: Mapping[str, object], field_name: str) -> int | None:
    value = message.get(field_name)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"campo '{field_name}' inválido")
    return value


def decode_message(payload: bytes | str | Mapping[str, object]) -> Message:
    if isinstance(payload, Mapping):
        raw: object = dict(payload)
    else:
        try:
            text = payload.decode("utf-8") if isinstance(payload, bytes) else payload
            raw = json.loads(text)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("payload não é um JSON UTF-8 válido") from exc

    if not isinstance(raw, dict):
        raise ValueError("mensagem Store deve ser um objeto JSON")

    message = cast(dict[str, object], raw)
    operation = required_string(message, "operation")
    if operation not in {"read", "write", "replicate", "ack"}:
        raise ValueError("campo 'operation' inválido")
    required_string(message, "request_id")
    required_string(message, "key")
    required_string(message, "origin_sync_id")
    required_string(message, "target_store_id")
    required_string(message, "timestamp")
    optional_int(message, "version")
    return message


@dataclass(frozen=True, slots=True)
class ApplyResult:
    status: Literal["applied", "duplicate", "stale", "conflict"]
    version: int
    value: object


class JsonState:
    def __init__(self, path: Path, node_id: str) -> None:
        self.path = path
        self.node_id = node_id
        self._lock = threading.RLock()
        self._state = self._load()

    def _initial(self) -> Message:
        return {
            "node_id": self.node_id,
            "key": "R",
            "value": None,
            "version": 0,
            "last_request_id": "",
            "timestamp": now_iso(),
            "operation_state": "initial",
            "applied_requests": {},
            "operations": {},
        }

    def _load(self) -> Message:
        if not self.path.is_file():
            return self._initial()
        try:
            raw: object = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"estado persistente inválido em {self.path}") from exc
        if not isinstance(raw, dict):
            raise RuntimeError(f"estado persistente inválido em {self.path}")
        state = cast(dict[str, object], raw)
        version = state.get("version")
        if isinstance(version, bool) or not isinstance(version, int) or version < 0:
            raise RuntimeError(f"versão persistente inválida em {self.path}")
        if not isinstance(state.get("applied_requests"), dict):
            state["applied_requests"] = {}
        if not isinstance(state.get("operations"), dict):
            state["operations"] = {}
        return state

    def _save_locked(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(f"{self.path.suffix}.tmp")
        serialized = json.dumps(
            self._state,
            ensure_ascii=False,
            indent=2,
            sort_keys=True,
        )
        temporary.write_text(f"{serialized}\n", encoding="utf-8")
        temporary.replace(self.path)

    def snapshot(self) -> Message:
        with self._lock:
            return cast(Message, json.loads(json.dumps(self._state)))

    def operation(self, request_id: str) -> Message | None:
        with self._lock:
            operations = cast(dict[str, object], self._state["operations"])
            operation = operations.get(request_id)
            if not isinstance(operation, dict):
                return None
            return cast(Message, json.loads(json.dumps(operation)))

    def record_operation(
        self,
        request_id: str,
        *,
        status: str,
        version: int,
        acked_backups: list[str] | None = None,
        missing_backups: list[str] | None = None,
    ) -> None:
        with self._lock:
            operations = cast(dict[str, object], self._state["operations"])
            operations[request_id] = {
                "status": status,
                "version": version,
                "acked_backups": acked_backups or [],
                "missing_backups": missing_backups or [],
                "timestamp": now_iso(),
            }
            self._state["operation_state"] = status
            self._save_locked()

    def apply(
        self,
        request_id: str,
        value: object,
        assigned_version: int | None,
    ) -> ApplyResult:
        with self._lock:
            applied = cast(dict[str, object], self._state["applied_requests"])
            existing = applied.get(request_id)
            current_version = cast(int, self._state["version"])
            current_value = self._state.get("value")

            if isinstance(existing, int):
                return ApplyResult("duplicate", existing, current_value)

            version = (
                current_version + 1
                if assigned_version is None
                else assigned_version
            )
            if version < current_version:
                return ApplyResult("stale", current_version, current_value)
            if version == current_version and current_version > 0:
                return ApplyResult("conflict", current_version, current_value)

            timestamp = now_iso()
            self._state.update(
                {
                    "key": "R",
                    "value": value,
                    "version": version,
                    "last_request_id": request_id,
                    "timestamp": timestamp,
                    "operation_state": "applied",
                }
            )
            applied[request_id] = version
            self._save_locked()
            return ApplyResult("applied", version, value)


class EventLogger:
    def __init__(
        self,
        node_id: str,
        role: str,
        log_path: Path,
        aggregate_path: Path | None = None,
        *,
        echo: bool = True,
    ) -> None:
        self.node_id = node_id
        self.role = role
        self.log_path = log_path
        self.aggregate_path = aggregate_path
        self.echo = echo
        self._lock = threading.Lock()

    def emit(self, event: str, **fields: object) -> Message:
        record: Message = {
            "timestamp": now_iso(),
            "node_id": self.node_id,
            "role": self.role,
            "request_id": fields.pop("request_id", ""),
            "event": event,
            "key": fields.pop("key", "R"),
            "value": fields.pop("value", None),
            "version": fields.pop("version", 0),
            "status": fields.pop("status", ""),
            "source": fields.pop("source", ""),
            "target": fields.pop("target", ""),
            "error": fields.pop("error", ""),
            **fields,
        }
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
        with self._lock:
            for path in (self.log_path, self.aggregate_path):
                if path is None:
                    continue
                path.parent.mkdir(parents=True, exist_ok=True)
                with path.open("a", encoding="utf-8") as output:
                    output.write(f"{line}\n")
                    output.flush()
        if self.echo:
            print(line, flush=True)
        return record


class FaultInjector:
    def __init__(
        self,
        mode: FaultMode = "none",
        stage: str = "idle",
        after_count: int = 0,
        request_id: str = "",
        once: bool = True,
    ) -> None:
        if mode not in {"none", "crash", "omit_receive", "omit_send"}:
            raise ValueError(f"FAIL_MODE inválido: {mode}")
        self.mode = mode
        self.stage = stage
        self.after_count = after_count
        self.request_id = request_id
        self.once = once
        self._count = 0
        self._triggered = False
        self._idle_active = False
        self._lock = threading.Lock()

    def arm_idle_omission(self) -> None:
        with self._lock:
            self._idle_active = True

    def suppresses_send(self) -> bool:
        """True quando o nó está vivo mas omitindo TODOS os envios (falha ociosa
        de omit_send). Uma omissão presa a um estágio (ex.: before_w4) NÃO
        suprime o heartbeat: o nó continua vivo, apenas aquela mensagem some."""
        with self._lock:
            return self._idle_active and self.mode == "omit_send"

    def should_trigger(
        self,
        stage: str,
        request_id: str,
        direction: Literal["receive", "send", "internal"],
    ) -> bool:
        with self._lock:
            if self.mode == "none":
                return False
            if self._idle_active:
                return (
                    (self.mode == "omit_receive" and direction == "receive")
                    or (self.mode == "omit_send" and direction == "send")
                )
            if stage != self.stage:
                return False
            if self.request_id and request_id != self.request_id:
                return False
            if self.once and self._triggered:
                return False
            if self.mode == "omit_receive" and direction != "receive":
                return False
            if self.mode == "omit_send" and direction not in {"send", "internal"}:
                return False
            self._count += 1
            if self._count <= self.after_count:
                return False
            self._triggered = True
            return True


@dataclass(slots=True)
class PendingWrite:
    request_id: str
    origin_sync_id: str
    value: object
    version: int
    started_at: float
    acked: set[str] = field(default_factory=lambda: set[str]())


class StoreNode:
    def __init__(
        self,
        *,
        node_id: str,
        role: Role,
        state: JsonState,
        publisher: Publisher,
        logger: EventLogger,
        replication_timeout: float = 3.0,
        fault: FaultInjector | None = None,
        crash_handler: CrashHandler | None = None,
        heartbeat_interval: float = 2.0,
        anti_entropy_interval: float = 0.0,
    ) -> None:
        if node_id not in VALID_STORE_IDS:
            raise ValueError(f"NODE_ID inválido: {node_id}")
        if role == "PRIMARY" and node_id != PRIMARY_ID:
            raise ValueError("somente store-1 pode ter ROLE=PRIMARY")
        if role == "BACKUP" and node_id not in BACKUP_IDS:
            raise ValueError("store-2 e store-3 devem ter ROLE=BACKUP")
        self.node_id = node_id
        self.role = role
        self.state = state
        self.publisher = publisher
        self.logger = logger
        self.replication_timeout = replication_timeout
        self.fault = fault or FaultInjector()
        self.crash_handler = crash_handler or self._exit_process
        self.heartbeat_interval = heartbeat_interval
        self.anti_entropy_interval = anti_entropy_interval
        self._pending: dict[str, PendingWrite] = {}
        self._pending_condition = threading.Condition()
        self._write_lock = threading.Lock()

    @staticmethod
    def _exit_process() -> NoReturn:
        os._exit(70)

    def _fault_action(
        self,
        stage: str,
        request_id: str,
        direction: Literal["receive", "send", "internal"],
    ) -> bool:
        if not self.fault.should_trigger(stage, request_id, direction):
            return False
        self.logger.emit(
            "crash" if self.fault.mode == "crash" else "omission",
            request_id=request_id,
            status=self.fault.mode,
            source=self.node_id,
            target=self.node_id,
            fail_stage=stage,
        )
        if self.fault.mode == "crash":
            self.crash_handler()
        return True

    def trigger_idle_fault(self) -> None:
        if self.fault.mode == "none" or self.fault.stage != "idle":
            return
        request_id = "idle"
        if self.fault.mode == "crash":
            self.logger.emit(
                "crash",
                request_id=request_id,
                status="crash",
                source=self.node_id,
                target=self.node_id,
                fail_stage="idle",
            )
            self.crash_handler()
        self.fault.arm_idle_omission()
        self.logger.emit(
            "omission",
            request_id=request_id,
            status=self.fault.mode,
            source=self.node_id,
            target=self.node_id,
            fail_stage="idle",
        )

    def emit_heartbeat(self) -> None:
        """Publica um PING de liveness. Em falha ociosa de omit_send o envio é
        suprimido, e o nó aparece como DOWN para os Syncs — exatamente o efeito
        desejado na demo de tolerância a falhas (Opção 2)."""
        if self.fault.suppresses_send():
            return
        snapshot = self.state.snapshot()
        message: Message = {
            "store_id": self.node_id,
            "role": self.role,
            "operation": "heartbeat",
            "request_id": "heartbeat",
            "key": "R",
            "value": None,
            "version": snapshot.get("version", 0),
            "origin_sync_id": self.node_id,
            "target_store_id": self.node_id,
            "timestamp": now_iso(),
        }
        try:
            self.publisher(HEARTBEAT_TOPIC, message)
        except (OSError, RuntimeError, TimeoutError) as exc:
            self.logger.emit(
                "heartbeat",
                request_id="heartbeat",
                status="failed",
                source=self.node_id,
                target=HEARTBEAT_TOPIC,
                error=str(exc),
            )

    def run_anti_entropy(self) -> None:
        """Reenvia o último estado aplicado aos backups (reparo idempotente).

        Fecha a janela em que um backup que perdeu um W3 só se atualizaria no
        próximo write. É unidirecional (primário -> backups), marcado com
        `repair=True` e NÃO participa do protocolo W1-W5 (sem W4/W5)."""
        if self.role != "PRIMARY" or self.fault.suppresses_send():
            return
        # Não reconcilie durante um write em andamento: reenviar o request_id
        # pendente como reparo poderia interferir no W3/W4 real e gerar um
        # timeout falso no primário.
        with self._pending_condition:
            if self._pending:
                return
        snapshot = self.state.snapshot()
        version = snapshot.get("version", 0)
        request_id = snapshot.get("last_request_id", "")
        if not isinstance(version, int) or version <= 0 or not request_id:
            return
        for backup_id in BACKUP_IDS:
            repair: Message = {
                "request_id": str(request_id),
                "operation": "replicate",
                "key": "R",
                "value": snapshot.get("value"),
                "version": version,
                "origin_sync_id": self.node_id,
                "source_store_id": self.node_id,
                "target_store_id": backup_id,
                "repair": True,
                "timestamp": now_iso(),
            }
            try:
                self.publisher(replication_topic(backup_id), repair)
            except (OSError, RuntimeError, TimeoutError):
                continue
        self.logger.emit(
            "anti_entropy",
            request_id=str(request_id),
            version=version,
            status="reconcile",
            source=self.node_id,
            target=",".join(BACKUP_IDS),
        )

    def handle_raw(
        self,
        topic: str,
        payload: bytes | str | Mapping[str, object],
    ) -> None:
        try:
            message = decode_message(payload)
        except ValueError as exc:
            self.logger.emit(
                "invalid_message",
                status="failed",
                source=topic,
                target=self.node_id,
                error=str(exc),
            )
            return
        self.handle_message(topic, message)

    def handle_message(self, topic: str, message: Message) -> None:
        request_id = required_string(message, "request_id")
        if self._fault_action("on_request", request_id, "receive"):
            return

        operation = required_string(message, "operation")
        if topic == request_topic(self.node_id):
            if operation == "write":
                self._handle_write(message)
                return
            if operation == "read":
                self._handle_read(message)
                return
        if (
            topic == replication_topic(self.node_id)
            and operation == "replicate"
            and self.role == "BACKUP"
        ):
            self._handle_replication(message)
            return
        if (
            topic == ack_topic(self.node_id)
            and operation == "ack"
            and self.role == "PRIMARY"
        ):
            self._handle_ack(message)
            return
        self.logger.emit(
            "invalid_message",
            request_id=request_id,
            status="failed",
            source=required_string(message, "origin_sync_id"),
            target=self.node_id,
            error=f"operação {operation} incompatível com tópico {topic}",
        )

    def _publish(
        self,
        topic: str,
        message: Message,
        *,
        stage: str,
        event: str,
        target: str,
    ) -> bool:
        request_id = required_string(message, "request_id")
        if self._fault_action(stage, request_id, "send"):
            return False
        try:
            self.publisher(topic, message)
        except (OSError, RuntimeError, TimeoutError) as exc:
            self.logger.emit(
                event,
                request_id=request_id,
                value=message.get("value"),
                version=message.get("version", 0),
                status="failed",
                source=self.node_id,
                target=target,
                error=str(exc),
            )
            return False
        return True

    def _handle_write(self, message: Message) -> None:
        request_id = required_string(message, "request_id")
        origin = required_string(message, "origin_sync_id")
        forwarded_by = message.get("forwarded_by")

        if self.role == "BACKUP":
            self.logger.emit(
                "W1",
                request_id=request_id,
                value=message.get("value"),
                status="received",
                source=origin,
                target=self.node_id,
            )
            forwarded = dict(message)
            forwarded.update(
                {
                    "target_store_id": PRIMARY_ID,
                    "forwarded_by": self.node_id,
                    "timestamp": now_iso(),
                }
            )
            if self._publish(
                request_topic(PRIMARY_ID),
                forwarded,
                stage="before_w2",
                event="W2",
                target=PRIMARY_ID,
            ):
                self.logger.emit(
                    "W2",
                    request_id=request_id,
                    value=message.get("value"),
                    status="forwarded",
                    source=self.node_id,
                    target=PRIMARY_ID,
                )
            return

        self.logger.emit(
            "W2" if isinstance(forwarded_by, str) else "W1",
            request_id=request_id,
            value=message.get("value"),
            status="received",
            source=forwarded_by if isinstance(forwarded_by, str) else origin,
            target=self.node_id,
        )
        with self._write_lock:
            self._primary_write(message)

    def _primary_write(self, message: Message) -> None:
        request_id = required_string(message, "request_id")
        origin = required_string(message, "origin_sync_id")
        value = message.get("value")
        existing_operation = self.state.operation(request_id)
        if (
            existing_operation is not None
            and existing_operation.get("status") == "success"
        ):
            version = cast(int, existing_operation["version"])
            acked = cast(list[str], existing_operation.get("acked_backups", []))
            self.logger.emit(
                "APPLY",
                request_id=request_id,
                value=value,
                version=version,
                status="duplicate",
                source=origin,
                target=self.node_id,
            )
            self._send_w5(request_id, origin, value, version, "success", acked)
            return

        result = self.state.apply(request_id, value, assigned_version=None)
        self.logger.emit(
            "APPLY",
            request_id=request_id,
            value=result.value,
            version=result.version,
            status=result.status,
            source=origin,
            target=self.node_id,
        )
        self.state.record_operation(
            request_id,
            status="partial",
            version=result.version,
            missing_backups=[str(backup_id) for backup_id in BACKUP_IDS],
        )

        if self._fault_action("after_primary_write", request_id, "internal"):
            return

        pending = PendingWrite(
            request_id=request_id,
            origin_sync_id=origin,
            value=value,
            version=result.version,
            started_at=time.monotonic(),
        )
        with self._pending_condition:
            self._pending[request_id] = pending

        for backup_id in BACKUP_IDS:
            replication: Message = {
                "request_id": request_id,
                "operation": "replicate",
                "key": "R",
                "value": value,
                "version": result.version,
                "origin_sync_id": origin,
                "source_store_id": self.node_id,
                "target_store_id": backup_id,
                "timestamp": now_iso(),
            }
            if self._publish(
                replication_topic(backup_id),
                replication,
                stage="before_w3",
                event="W3",
                target=backup_id,
            ):
                self.logger.emit(
                    "W3",
                    request_id=request_id,
                    value=value,
                    version=result.version,
                    status="sent",
                    source=self.node_id,
                    target=backup_id,
                )

        deadline = time.monotonic() + self.replication_timeout
        with self._pending_condition:
            while pending.acked != set(BACKUP_IDS):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._pending_condition.wait(timeout=remaining)
            acked = sorted(pending.acked)
            self._pending.pop(request_id, None)

        missing: list[str] = sorted(set(BACKUP_IDS) - set(acked))
        duration_ms = round((time.monotonic() - pending.started_at) * 1000, 3)
        if missing:
            self.state.record_operation(
                request_id,
                status="timeout",
                version=result.version,
                acked_backups=acked,
                missing_backups=missing,
            )
            self.logger.emit(
                "timeout",
                request_id=request_id,
                value=value,
                version=result.version,
                status="timeout",
                source=self.node_id,
                target=origin,
                error=f"ACK ausente de {','.join(missing)}",
                acked_backups=acked,
                missing_backups=missing,
                duration_ms=duration_ms,
            )
            self._send_w5(
                request_id,
                origin,
                value,
                result.version,
                "timeout",
                acked,
                missing,
                duration_ms=duration_ms,
            )
            return

        self.state.record_operation(
            request_id,
            status="success",
            version=result.version,
            acked_backups=acked,
        )
        self._send_w5(
            request_id,
            origin,
            value,
            result.version,
            "success",
            acked,
            duration_ms=duration_ms,
        )

    def _handle_replication(self, message: Message) -> None:
        request_id = required_string(message, "request_id")
        origin = required_string(message, "origin_sync_id")
        is_repair = bool(message.get("repair"))
        version = optional_int(message, "version")
        if version is None or version == 0:
            self.logger.emit(
                "W3",
                request_id=request_id,
                status="failed",
                source=PRIMARY_ID,
                target=self.node_id,
                error="replicação sem versão positiva",
            )
            return
        result = self.state.apply(request_id, message.get("value"), version)
        self.logger.emit(
            "APPLY",
            request_id=request_id,
            value=result.value,
            version=result.version,
            status=result.status,
            source=PRIMARY_ID,
            target=self.node_id,
        )
        if result.status not in {"applied", "duplicate"}:
            return
        if is_repair:
            # Reparo de anti-entropia: reconcilia o backup sem participar do
            # protocolo (não envia W4 para não gerar ACKs espúrios ao primário).
            return
        ack: Message = {
            "request_id": request_id,
            "operation": "ack",
            "key": "R",
            "value": result.value,
            "version": result.version,
            "origin_sync_id": origin,
            "source_store_id": self.node_id,
            "target_store_id": PRIMARY_ID,
            "status": result.status,
            "timestamp": now_iso(),
        }
        if self._publish(
            ack_topic(PRIMARY_ID),
            ack,
            stage="before_w4",
            event="W4",
            target=PRIMARY_ID,
        ):
            self.logger.emit(
                "W4",
                request_id=request_id,
                value=result.value,
                version=result.version,
                status=result.status,
                source=self.node_id,
                target=PRIMARY_ID,
            )

    def _handle_ack(self, message: Message) -> None:
        request_id = required_string(message, "request_id")
        source = required_string(message, "source_store_id")
        ack_status = required_string(message, "status")
        version = optional_int(message, "version") or 0
        accepted = False
        with self._pending_condition:
            pending = self._pending.get(request_id)
            if (
                pending is not None
                and source in BACKUP_IDS
                and version == pending.version
                and ack_status in {"applied", "duplicate"}
            ):
                pending.acked.add(source)
                accepted = True
                self._pending_condition.notify_all()
        self.logger.emit(
            "W4",
            request_id=request_id,
            value=message.get("value"),
            version=version,
            status="accepted" if accepted else "ignored",
            source=source,
            target=self.node_id,
        )

    def _send_w5(
        self,
        request_id: str,
        origin: str,
        value: object,
        version: int,
        operation_status: str,
        acked: list[str],
        missing: list[str] | None = None,
        *,
        duration_ms: float = 0.0,
    ) -> None:
        response: Message = {
            "request_id": request_id,
            "operation": "write",
            "event": "W5",
            "key": "R",
            "value": value,
            "version": version,
            "origin_sync_id": origin,
            "target_store_id": origin,
            "source_store_id": self.node_id,
            "status": operation_status,
            "acked_backups": acked,
            "missing_backups": missing or [],
            "duration_ms": duration_ms,
            "timestamp": now_iso(),
        }
        if self._publish(
            response_topic(origin),
            response,
            stage="before_w5",
            event="W5",
            target=origin,
        ):
            self.logger.emit(
                "W5",
                request_id=request_id,
                value=value,
                version=version,
                status=operation_status,
                source=self.node_id,
                target=origin,
                acked_backups=acked,
                missing_backups=missing or [],
                duration_ms=duration_ms,
            )

    def _handle_read(self, message: Message) -> None:
        request_id = required_string(message, "request_id")
        origin = required_string(message, "origin_sync_id")
        snapshot = self.state.snapshot()
        self.logger.emit(
            "R1",
            request_id=request_id,
            status="received",
            source=origin,
            target=self.node_id,
            value=snapshot.get("value"),
            version=snapshot.get("version", 0),
        )
        response: Message = {
            "request_id": request_id,
            "operation": "read",
            "event": "R2",
            "key": "R",
            "value": snapshot.get("value"),
            "version": snapshot.get("version", 0),
            "origin_sync_id": origin,
            "source_store_id": self.node_id,
            "target_store_id": origin,
            "status": "success",
            "timestamp": now_iso(),
        }
        if self._publish(
            response_topic(origin),
            response,
            stage="before_r2",
            event="R2",
            target=origin,
        ):
            self.logger.emit(
                "R2",
                request_id=request_id,
                value=snapshot.get("value"),
                version=snapshot.get("version", 0),
                status="success",
                source=self.node_id,
                target=origin,
            )


class MqttRuntime:
    def __init__(
        self,
        *,
        node_id: str,
        role: Role,
        host: str,
        port: int,
        connect_timeout: float,
        publish_timeout: float,
        node_factory: Callable[[Publisher], StoreNode],
        ready_file: Path,
        username: str = "",
        password: str = "",
    ) -> None:
        self.node_id = node_id
        self.role = role
        self.host = host
        self.port = port
        self.connect_timeout = connect_timeout
        self.publish_timeout = publish_timeout
        self.ready_file = ready_file
        self.ready = threading.Event()
        self.executor = ThreadPoolExecutor(
            max_workers=8,
            thread_name_prefix=f"{node_id}-worker",
        )
        self.client = Client(
            callback_api_version=CallbackAPIVersion.VERSION2,
            client_id=f"{node_id}-mqtt-client",
        )
        if username:
            self.client.username_pw_set(username, password or None)
        self.node = node_factory(self.publish)
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_message = self.on_message

    def publish(self, topic: str, message: Message) -> None:
        if not self.ready.wait(timeout=self.publish_timeout):
            raise TimeoutError("cliente MQTT do Store indisponível")
        payload = json.dumps(message, ensure_ascii=False, separators=(",", ":"))
        result = self.client.publish(topic, payload, qos=1)
        if result.rc != MQTTErrorCode.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"publish retornou {result.rc.name}")
        result.wait_for_publish(timeout=self.publish_timeout)
        if not result.is_published():
            raise TimeoutError(f"publicação em {topic} excedeu o prazo")

    def on_connect(
        self,
        client: Client,
        _userdata: object,
        _flags: ConnectFlags,
        reason_code: ReasonCode,
        _properties: Properties | None,
    ) -> None:
        if reason_code.is_failure:
            self.ready.clear()
            return
        topics = [(request_topic(self.node_id), 1)]
        if self.role == "PRIMARY":
            topics.append((ack_topic(self.node_id), 1))
        else:
            topics.append((replication_topic(self.node_id), 1))
        result, _message_id = client.subscribe(topics)
        if result != MQTTErrorCode.MQTT_ERR_SUCCESS:
            self.ready.clear()
            return
        self.ready.set()
        self.ready_file.parent.mkdir(parents=True, exist_ok=True)
        self.ready_file.write_text("ready\n", encoding="utf-8")
        self.node.logger.emit(
            "ready",
            status="success",
            source=self.node_id,
            target=self.host,
        )

    def on_disconnect(
        self,
        _client: Client,
        _userdata: object,
        _flags: DisconnectFlags,
        reason_code: ReasonCode,
        _properties: Properties | None,
    ) -> None:
        self.ready.clear()
        self.ready_file.unlink(missing_ok=True)
        if reason_code.is_failure:
            self.node.logger.emit(
                "mqtt_disconnect",
                status="failed",
                source=self.host,
                target=self.node_id,
                error=str(reason_code),
            )

    def on_message(
        self,
        _client: Client,
        _userdata: object,
        mqtt_message: MQTTMessage,
    ) -> None:
        self.executor.submit(
            self.node.handle_raw,
            mqtt_message.topic,
            bytes(mqtt_message.payload),
        )

    def run(self) -> None:
        self.ready_file.unlink(missing_ok=True)
        deadline = time.monotonic() + self.connect_timeout
        while True:
            try:
                result = self.client.connect(self.host, self.port, keepalive=30)
                if result != MQTTErrorCode.MQTT_ERR_SUCCESS:
                    raise RuntimeError(f"connect retornou {result.name}")
                break
            except (OSError, RuntimeError) as exc:
                if time.monotonic() >= deadline:
                    raise RuntimeError("Mosquitto indisponível para o Store") from exc
                time.sleep(0.5)

        idle_delay = self.node.fault.after_count
        if self.node.fault.mode != "none" and self.node.fault.stage == "idle":
            timer = threading.Timer(idle_delay, self.node.trigger_idle_fault)
            timer.daemon = True
            timer.start()

        background_stop = threading.Event()

        def heartbeat_loop() -> None:
            while not background_stop.wait(self.node.heartbeat_interval):
                if self.ready.is_set():
                    self.node.emit_heartbeat()

        threading.Thread(
            target=heartbeat_loop,
            name=f"{self.node_id}-heartbeat",
            daemon=True,
        ).start()

        # Anti-entropia: só o primário reconcilia os backups periodicamente.
        if self.role == "PRIMARY" and self.node.anti_entropy_interval > 0:

            def anti_entropy_loop() -> None:
                while not background_stop.wait(self.node.anti_entropy_interval):
                    if self.ready.is_set():
                        self.node.run_anti_entropy()

            threading.Thread(
                target=anti_entropy_loop,
                name=f"{self.node_id}-anti-entropy",
                daemon=True,
            ).start()

        try:
            self.client.loop_forever(retry_first_connection=True)
        finally:
            background_stop.set()
            self.ready.clear()
            self.ready_file.unlink(missing_ok=True)
            self.executor.shutdown(wait=False, cancel_futures=True)


def main() -> int:
    node_id = os.getenv("NODE_ID", "store-unknown")
    role_raw = os.getenv("ROLE", "BACKUP").upper()
    if role_raw not in {"PRIMARY", "BACKUP"}:
        raise ValueError("ROLE deve ser PRIMARY ou BACKUP")
    role = cast(Role, role_raw)
    state_path = Path(os.getenv("STATE_FILE", "/data/state.json"))
    event_log = Path(os.getenv("EVENT_LOG_FILE", "/data/events.jsonl"))
    aggregate_raw = os.getenv("AGGREGATE_LOG_FILE", "/shared/store-events.jsonl")
    aggregate_log = Path(aggregate_raw) if aggregate_raw else None
    replication_timeout = positive_float(
        os.getenv("REPLICATION_TIMEOUT_SECONDS", "3"),
        "REPLICATION_TIMEOUT_SECONDS",
    )
    heartbeat_interval = positive_float(
        os.getenv("HEARTBEAT_INTERVAL_SECONDS", "2"),
        "HEARTBEAT_INTERVAL_SECONDS",
    )
    # 0 desativa a anti-entropia; padrão ativo apenas faz efeito no primário.
    anti_entropy_interval = float(os.getenv("ANTI_ENTROPY_INTERVAL_SECONDS", "10"))
    fault_mode_raw = os.getenv("FAIL_MODE", "none")
    if fault_mode_raw not in {"none", "crash", "omit_receive", "omit_send"}:
        raise ValueError(f"FAIL_MODE inválido: {fault_mode_raw}")
    fault = FaultInjector(
        mode=cast(FaultMode, fault_mode_raw),
        stage=os.getenv("FAIL_STAGE", "idle"),
        after_count=non_negative_int(
            os.getenv("FAIL_AFTER_COUNT", "0"),
            "FAIL_AFTER_COUNT",
        ),
        request_id=os.getenv("FAIL_REQUEST_ID", ""),
        once=env_bool("FAIL_ONCE", True),
    )
    logger = EventLogger(node_id, role, event_log, aggregate_log)
    state = JsonState(state_path, node_id)

    def node_factory(publisher: Publisher) -> StoreNode:
        return StoreNode(
            node_id=node_id,
            role=role,
            state=state,
            publisher=publisher,
            logger=logger,
            replication_timeout=replication_timeout,
            fault=fault,
            heartbeat_interval=heartbeat_interval,
            anti_entropy_interval=anti_entropy_interval,
        )

    runtime = MqttRuntime(
        node_id=node_id,
        role=role,
        host=os.getenv("MQTT_HOST", "mosquitto"),
        port=int(os.getenv("MQTT_PORT", "1883")),
        connect_timeout=positive_float(
            os.getenv("MQTT_CONNECT_TIMEOUT", "60"),
            "MQTT_CONNECT_TIMEOUT",
        ),
        publish_timeout=positive_float(
            os.getenv("MQTT_OPERATION_TIMEOUT", "5"),
            "MQTT_OPERATION_TIMEOUT",
        ),
        node_factory=node_factory,
        ready_file=Path(os.getenv("READY_FILE", "/tmp/store-ready")),
        username=os.getenv("MQTT_USERNAME", ""),
        password=os.getenv("MQTT_PASSWORD", ""),
    )
    runtime.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
