from __future__ import annotations

import argparse
import json
import re
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import cast

DEFAULT_LOG_FILE = Path("shared/resource.log")
DEFAULT_STORE_LOG_FILE = Path("shared/store-events.jsonl")
LINE_PATTERN = re.compile(
    r"^(?P<kind>ENTER|EXIT) "
    r"sync=(?P<sync>\S+) "
    r"client=(?P<client>\S+) "
    r"request=(?P<request>\S+) "
    r"time=(?P<time>\S+)$"
)


@dataclass(frozen=True, slots=True)
class ResourceEvent:
    kind: str
    sync_id: str
    client_id: str
    request_id: str
    timestamp: datetime
    line_number: int
    raw_line: str

    @property
    def identity(self) -> tuple[str, str, str]:
        return self.sync_id, self.client_id, self.request_id


@dataclass(frozen=True, slots=True)
class StoreValidationReport:
    events: int
    successful_writes: int
    partial_writes: int
    violations: list[str]
    warnings: list[str]
    final_versions: dict[str, int]


def parse_event(line: str, line_number: int) -> ResourceEvent:
    match = LINE_PATTERN.fullmatch(line)
    if match is None:
        raise ValueError("formato inválido")

    try:
        timestamp = datetime.fromisoformat(match.group("time"))
    except ValueError as exc:
        raise ValueError("timestamp inválido") from exc

    if timestamp.tzinfo is None:
        raise ValueError("timestamp sem fuso horário")

    return ResourceEvent(
        kind=match.group("kind"),
        sync_id=match.group("sync"),
        client_id=match.group("client"),
        request_id=match.group("request"),
        timestamp=timestamp,
        line_number=line_number,
        raw_line=line,
    )


def validate_lines(lines: Sequence[str]) -> tuple[int, int, list[str]]:
    inside: ResourceEvent | None = None
    violations: list[str] = []
    enters = 0
    exits = 0

    for line_number, raw_line in enumerate(lines, start=1):
        line = raw_line.strip()
        if not line:
            continue

        try:
            event = parse_event(line, line_number)
        except ValueError as exc:
            violations.append(f"linha {line_number}: {exc}: {line}")
            continue

        if event.kind == "ENTER":
            enters += 1
            if inside is not None:
                violations.append(
                    f"linha {line_number}: ENTER enquanto o recurso está ocupado "
                    f"desde a linha {inside.line_number}: {line}"
                )
            else:
                inside = event
            continue

        exits += 1
        if inside is None:
            violations.append(f"linha {line_number}: EXIT sem ENTER: {line}")
        elif event.identity != inside.identity:
            violations.append(
                f"linha {line_number}: EXIT não corresponde ao ENTER da linha "
                f"{inside.line_number}: {line}"
            )
        else:
            inside = None

    if inside is not None:
        violations.append(
            f"linha {inside.line_number}: ENTER sem EXIT correspondente: "
            f"{inside.raw_line}"
        )

    return enters, exits, violations


def parse_store_event(line: str, line_number: int) -> dict[str, object]:
    try:
        raw: object = json.loads(line)
    except json.JSONDecodeError as exc:
        raise ValueError("JSON inválido") from exc
    if not isinstance(raw, dict):
        raise ValueError("evento deve ser um objeto JSON")
    event = cast(dict[str, object], raw)
    required_strings = ("timestamp", "node_id", "role", "event", "status")
    for field_name in required_strings:
        value = event.get(field_name)
        if not isinstance(value, str):
            raise ValueError(f"campo '{field_name}' inválido")
    try:
        timestamp = datetime.fromisoformat(cast(str, event["timestamp"]))
    except ValueError as exc:
        raise ValueError("timestamp inválido") from exc
    if timestamp.tzinfo is None:
        raise ValueError("timestamp sem fuso horário")
    version = event.get("version", 0)
    if isinstance(version, bool) or not isinstance(version, int) or version < 0:
        raise ValueError("campo 'version' inválido")
    event["_line_number"] = line_number
    event["_timestamp_value"] = timestamp
    return event


def validate_store_lines(lines: Sequence[str]) -> StoreValidationReport:
    events: list[dict[str, object]] = []
    violations: list[str] = []
    warnings: list[str] = []

    for line_number, raw_line in enumerate(lines, start=1):
        line = raw_line.strip()
        if not line:
            continue
        try:
            events.append(parse_store_event(line, line_number))
        except ValueError as exc:
            violations.append(f"Store linha {line_number}: {exc}: {line[:200]}")

    events.sort(key=lambda item: cast(datetime, item["_timestamp_value"]))
    by_request: dict[str, list[tuple[int, dict[str, object]]]] = defaultdict(list)
    for index, event in enumerate(events):
        request_id = event.get("request_id")
        if isinstance(request_id, str) and request_id:
            by_request[request_id].append((index, event))

    successful_primary_w5 = [
        (index, event)
        for index, event in enumerate(events)
        if event["event"] == "W5"
        and event["role"] == "PRIMARY"
        and event["status"] == "success"
    ]
    partial_primary_w5 = [
        event
        for event in events
        if event["event"] == "W5"
        and event["role"] == "PRIMARY"
        and event["status"] != "success"
    ]
    successful_request_ids = {
        cast(str, event["request_id"])
        for _index, event in successful_primary_w5
        if isinstance(event.get("request_id"), str)
    }
    partial_request_ids = {
        cast(str, event["request_id"])
        for event in partial_primary_w5
        if isinstance(event.get("request_id"), str)
    }

    for w5_index, w5 in successful_primary_w5:
        request_id = cast(str, w5["request_id"])
        request_events = by_request.get(request_id, [])
        sync_w1 = [
            event
            for _index, event in request_events
            if event["event"] == "W1"
            and event["role"] == "SYNC"
            and event["status"] == "sent"
        ]
        if not sync_w1:
            violations.append(f"{request_id}: W5 success sem W1 do Cluster Sync")
        else:
            first_target = sync_w1[0].get("target")
            if first_target in {"store-2", "store-3"}:
                has_w2 = any(
                    event["event"] == "W2"
                    and event.get("source") == first_target
                    and event.get("target") == "store-1"
                    for _index, event in request_events
                )
                if not has_w2:
                    violations.append(
                        f"{request_id}: W1 enviado a {first_target} sem W2 ao primário"
                    )

        accepted_sources = {
            cast(str, event.get("source"))
            for index, event in request_events
            if index < w5_index
            and event["event"] == "W4"
            and event["role"] == "PRIMARY"
            and event["status"] == "accepted"
        }
        if accepted_sources != {"store-2", "store-3"}:
            violations.append(
                f"{request_id}: W5 success sem W4 aceito dos dois backups; "
                f"recebidos={sorted(accepted_sources)}"
            )
        acked = w5.get("acked_backups")
        if acked != ["store-2", "store-3"]:
            violations.append(
                f"{request_id}: W5 success declarou ACKs inválidos: {acked}"
            )

    applied_once: dict[tuple[str, str], int] = defaultdict(int)
    last_version: dict[str, int] = {}
    final_state: dict[str, tuple[int, object]] = {}
    for event in events:
        if event["event"] != "APPLY":
            continue
        node_id = cast(str, event["node_id"])
        request_id = event.get("request_id")
        version = cast(int, event.get("version", 0))
        previous = last_version.get(node_id)
        if previous is not None and version < previous:
            violations.append(
                f"{node_id}: versão retrocedeu de {previous} para {version}"
            )
        last_version[node_id] = max(previous or 0, version)
        if event["status"] == "applied":
            if isinstance(request_id, str):
                applied_once[(node_id, request_id)] += 1
            final_state[node_id] = (version, event.get("value"))

    for (node_id, request_id), count in sorted(applied_once.items()):
        if count > 1:
            violations.append(
                f"{request_id}: aplicado {count} vezes em {node_id}; "
                "idempotência violada"
            )

    failure_events = [
        event
        for event in events
        if event["event"] in {"crash", "omission"}
        or (
            event["event"] in {"timeout", "W5"}
            and event["status"] not in {"success", "received", "sent"}
        )
    ]
    if partial_primary_w5:
        for event in partial_primary_w5:
            warnings.append(
                f"{event.get('request_id')}: operação parcial/timeout; "
                f"status={event.get('status')}, "
                f"ACKs={event.get('acked_backups', [])}, "
                f"ausentes={event.get('missing_backups', [])}"
            )
    primary_applied_ids = {
        cast(str, event["request_id"])
        for event in events
        if event["event"] == "APPLY"
        and event["role"] == "PRIMARY"
        and event["status"] == "applied"
        and isinstance(event.get("request_id"), str)
    }
    for request_id in sorted(primary_applied_ids - successful_request_ids):
        if request_id in partial_request_ids:
            continue
        partial_request_ids.add(request_id)
        warnings.append(
            f"{request_id}: primário aplicou localmente, mas não há W5 de "
            "sucesso; atualização parcial após crash/omissão/timeout"
        )

    if not failure_events and final_state:
        expected_nodes = {"store-1", "store-2", "store-3"}
        if set(final_state) != expected_nodes:
            violations.append(
                "execução normal terminou sem estado final nos três Stores; "
                f"presentes={sorted(final_state)}"
            )
        elif len(
            {
                (state[0], json.dumps(state[1], ensure_ascii=False, sort_keys=True))
                for state in final_state.values()
            }
        ) != 1:
            rendered = {
                node_id: {"version": state[0], "value": state[1]}
                for node_id, state in final_state.items()
            }
            violations.append(f"réplicas divergentes ao final: {rendered}")

    failed_sync_requests = {
        cast(str, event["request_id"])
        for event in events
        if event["role"] == "SYNC"
        and (
            (event["event"] == "timeout" and event["status"] == "timeout")
            or (event["event"] == "W5" and event["status"] != "success")
        )
        and isinstance(event.get("request_id"), str)
    }
    for request_id in sorted(failed_sync_requests):
        has_release = any(
            event["event"] == "SYNC_RELEASE" and event["status"] == "success"
            for _index, event in by_request.get(request_id, [])
        )
        if not has_release:
            violations.append(
                f"{request_id}: Sync sofreu timeout/falha sem registrar "
                "SYNC_RELEASE; possível retenção da seção crítica"
            )

    return StoreValidationReport(
        events=len(events),
        successful_writes=len(successful_primary_w5),
        partial_writes=len(partial_request_ids),
        violations=violations,
        warnings=warnings,
        final_versions={
            node_id: state[0] for node_id, state in sorted(final_state.items())
        },
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Valida exclusão mútua e o protocolo replicado do TP03."
    )
    parser.add_argument(
        "log_file",
        nargs="?",
        type=Path,
        default=DEFAULT_LOG_FILE,
        help="arquivo de log (padrão: shared/resource.log)",
    )
    parser.add_argument(
        "--store-log",
        type=Path,
        default=DEFAULT_STORE_LOG_FILE,
        help="log JSONL ou diretório com logs store-events-*.jsonl",
    )
    parser.add_argument(
        "--resource-only",
        action="store_true",
        help="valida apenas o log ENTER/EXIT legado do TP02",
    )
    return parser.parse_args()


def resolve_store_logs(path: Path) -> list[Path]:
    if path.is_dir():
        return sorted(path.glob("store-events-*.jsonl"))
    if path.is_file():
        return [path]
    if path.name == DEFAULT_STORE_LOG_FILE.name:
        return sorted(path.parent.glob("store-events-*.jsonl"))
    return []


def main() -> int:
    args = parse_args()
    log_file: Path = args.log_file
    if not log_file.is_file():
        print(f"Arquivo não encontrado: {log_file}")
        return 2

    try:
        lines = log_file.read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        print(f"Não foi possível ler {log_file}: {exc}")
        return 2

    enters, exits, violations = validate_lines(lines)
    non_empty_lines = sum(bool(line.strip()) for line in lines)

    print("===== VALIDAÇÃO DA EXCLUSÃO MÚTUA =====")
    print(f"Arquivo: {log_file}")
    print(f"Total de linhas: {non_empty_lines}")
    print(f"Total de ENTER: {enters}")
    print(f"Total de EXIT: {exits}")
    print(f"Violações: {len(violations)}")

    store_report: StoreValidationReport | None = None
    if not args.resource_only:
        store_log: Path = args.store_log
        store_logs = resolve_store_logs(store_log)
        if not store_logs:
            print(f"\nArquivo Store não encontrado: {store_log}")
            return 2
        try:
            store_lines = [
                line
                for path in store_logs
                for line in path.read_text(encoding="utf-8").splitlines()
            ]
        except OSError as exc:
            print(f"\nNão foi possível ler os logs Store: {exc}")
            return 2
        store_report = validate_store_lines(store_lines)
        violations.extend(store_report.violations)
        print("\n===== VALIDAÇÃO DO CLUSTER STORE =====")
        print(f"Arquivos: {', '.join(str(path) for path in store_logs)}")
        print(f"Eventos JSONL: {store_report.events}")
        print(f"W5 de sucesso: {store_report.successful_writes}")
        print(f"Operações parciais: {store_report.partial_writes}")
        print(f"Versões finais: {store_report.final_versions}")
        print(f"Alertas esperados de falha: {len(store_report.warnings)}")
        for warning in store_report.warnings[:20]:
            print(f"- ALERTA: {warning}")

    if violations:
        print("\nResultado geral: FALHA")
        for violation in violations[:20]:
            print(f"- {violation}")
        if len(violations) > 20:
            print(f"- ... e mais {len(violations) - 20} violação(ões)")
        return 1

    print("\nResultado geral: OK")
    print(
        "Exclusão mútua, protocolo de replicação, versões e idempotência "
        "estão consistentes."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
