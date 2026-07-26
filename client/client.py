from __future__ import annotations

import os
import random
import time
from datetime import UTC, datetime
from typing import cast
from urllib.parse import urlsplit, urlunsplit

import requests
from requests import Response, Session
from requests.exceptions import JSONDecodeError, RequestException


def positive_int_from_env(name: str, default: int) -> int:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default

    try:
        value = int(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} deve ser um número inteiro") from exc

    if value <= 0:
        raise ValueError(f"{name} deve ser maior que zero")
    return value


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


CLIENT_ID = os.getenv("CLIENT_ID", "client-unknown")
SYNC_URL = os.getenv("SYNC_URL", "http://sync1:8000/request")
MIN_REQUESTS = positive_int_from_env("MIN_REQUESTS", 10)
MAX_REQUESTS = positive_int_from_env("MAX_REQUESTS", 50)
REQUEST_TIMEOUT = positive_float_from_env("REQUEST_TIMEOUT", 120.0)
HEALTH_TIMEOUT = positive_float_from_env("HEALTH_TIMEOUT", 2.0)

if MIN_REQUESTS > MAX_REQUESTS:
    raise ValueError("MIN_REQUESTS não pode ser maior que MAX_REQUESTS")


class Color:
    RESET = "\033[0m"
    BOLD = "\033[1m"
    CYAN = "\033[36m"
    YELLOW = "\033[33m"
    GREEN = "\033[32m"
    RED = "\033[31m"


def now_ms() -> int:
    return int(time.time() * 1000)


def now_iso() -> str:
    return datetime.now(UTC).isoformat()


def log(message: str, color: str | None = None) -> None:
    line = f"[{now_iso()}] [{CLIENT_ID}] {message}"
    if color:
        line = f"{color}{line}{Color.RESET}"
    print(line, flush=True)


def health_url(sync_url: str) -> str:
    parsed = urlsplit(sync_url)
    path = parsed.path.rstrip("/")
    if path.endswith("/request"):
        path = f"{path[: -len('/request')]}/health"
    else:
        path = f"{path}/health"
    return urlunsplit((parsed.scheme, parsed.netloc, path, "", ""))


def wait_for_sync(session: Session) -> None:
    url = health_url(SYNC_URL)

    while True:
        try:
            response = session.get(url, timeout=HEALTH_TIMEOUT)
            if response.status_code == 200:
                log(f"Nó Sync disponível: {url}")
                return
            log(f"Nó Sync ainda indisponível: HTTP {response.status_code}")
        except RequestException as exc:
            log(f"Nó Sync ainda indisponível: {exc}")

        time.sleep(1)


def response_body(response: Response) -> dict[str, object] | None:
    try:
        data = cast(object, response.json())
    except JSONDecodeError:
        return None
    return cast(dict[str, object], data) if isinstance(data, dict) else None


def main() -> int:
    failures = 0

    with requests.Session() as session:
        wait_for_sync(session)
        total_requests = random.randint(MIN_REQUESTS, MAX_REQUESTS)
        log(f"Iniciando cliente. Total de pedidos: {total_requests}")

        for request_number in range(1, total_requests + 1):
            timestamp = now_ms()
            request_id = f"{CLIENT_ID}-{timestamp}-{request_number}"
            payload = {
                "client_id": CLIENT_ID,
                "request_id": request_id,
                "timestamp": timestamp,
            }

            log(
                f"Enviando pedido {request_number}/{total_requests}: {request_id}",
                Color.CYAN,
            )

            try:
                response = session.post(
                    SYNC_URL,
                    json=payload,
                    timeout=REQUEST_TIMEOUT,
                )
            except RequestException as exc:
                failures += 1
                log(f"Erro ao enviar pedido {request_id}: {exc}", Color.RED)
            else:
                data = response_body(response)
                if (
                    response.status_code == 200
                    and data is not None
                    and data.get("status") == "COMMITTED"
                ):
                    log(f"COMMITTED recebido: {request_id}", Color.GREEN + Color.BOLD)
                else:
                    failures += 1
                    body = data if data is not None else response.text[:500]
                    log(
                        f"Resposta inesperada: status={response.status_code}, "
                        f"body={body}",
                        Color.RED,
                    )

            if request_number < total_requests:
                sleep_time = random.uniform(1, 5)
                log(
                    f"Aguardando {sleep_time:.2f}s antes do próximo pedido",
                    Color.YELLOW,
                )
                time.sleep(sleep_time)

    if failures:
        log(
            f"Cliente finalizado com {failures} pedido(s) sem confirmação",
            Color.RED + Color.BOLD,
        )
        return 1

    log("Cliente finalizado com sucesso", Color.GREEN + Color.BOLD)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
