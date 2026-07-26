from __future__ import annotations

import argparse
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

DEFAULT_LOG_FILE = Path("shared/resource.log")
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


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Valida a exclusão mútua registrada no recurso compartilhado."
    )
    parser.add_argument(
        "log_file",
        nargs="?",
        type=Path,
        default=DEFAULT_LOG_FILE,
        help="arquivo de log (padrão: shared/resource.log)",
    )
    return parser.parse_args()


def main() -> int:
    log_file: Path = parse_args().log_file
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

    print("===== VALIDAÇÃO DO RECURSO R =====")
    print(f"Arquivo: {log_file}")
    print(f"Total de linhas: {non_empty_lines}")
    print(f"Total de ENTER: {enters}")
    print(f"Total de EXIT: {exits}")
    print(f"Violações: {len(violations)}")

    if violations:
        print("\nResultado: FALHA")
        for violation in violations[:20]:
            print(f"- {violation}")
        if len(violations) > 20:
            print(f"- ... e mais {len(violations) - 20} violação(ões)")
        return 1

    print("\nResultado: OK")
    print("Todos os acessos ao recurso estão completos e corretamente pareados.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
