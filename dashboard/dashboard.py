"""Dashboard ao vivo da arquitetura (TP03 - Cluster Sync + Cluster Store).

Serviço somente-leitura que observa a arquitetura e a expõe numa página web:

- Fila de exclusão mútua de cada Sync e quem está na seção crítica.
- Fluxo W1 -> W2 -> W3 -> W4 -> W5 da última escrita replicada.
- Versão e liveness (UP/SUSPECT/DOWN) de cada réplica do Cluster Store.
- Falhas injetadas recentes (crash / omissão).

As fontes são apenas leitura: os logs agregados em `shared/` (escritos pelos
nós) e o endpoint `/health` de cada Sync. O dashboard nunca escreve nem
publica no MQTT — é uma face de observabilidade da arquitetura hospedada.
"""

from __future__ import annotations

import asyncio
import json
import os
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, StreamingResponse

SHARED_DIR = Path(os.getenv("SHARED_DIR", "/shared"))
RESOURCE_FILE = SHARED_DIR / os.getenv("RESOURCE_FILENAME", "resource.log")
SYNC_URLS = [
    url.strip().rstrip("/")
    for url in os.getenv("SYNC_URLS", "http://sync1:8000").split(",")
    if url.strip()
]
DASHBOARD_PORT = int(os.getenv("DASHBOARD_PORT", "8080"))
POLL_INTERVAL = float(os.getenv("DASHBOARD_POLL_INTERVAL", "1.0"))
EVENT_TAIL = int(os.getenv("DASHBOARD_EVENT_TAIL", "4000"))
STORE_IDS = ("store-1", "store-2", "store-3")
WRITE_STAGES = ("W1", "W2", "W3", "W4", "W5")

app = FastAPI(title="TP03 — Dashboard da Arquitetura")


def _iter_event_files() -> list[Path]:
    if not SHARED_DIR.is_dir():
        return []
    return sorted(SHARED_DIR.glob("store-events-*.jsonl"))


def _read_events() -> list[dict[str, Any]]:
    """Lê os últimos EVENT_TAIL registros de todos os logs de eventos."""
    records: list[dict[str, Any]] = []
    for path in _iter_event_files():
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except OSError:
            continue
        for line in lines[-EVENT_TAIL:]:
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(record, dict):
                records.append(record)
    records.sort(key=lambda item: str(item.get("timestamp", "")))
    return records


def _fetch_health(url: str) -> dict[str, Any]:
    endpoint = f"{url}/health"
    try:
        with urllib.request.urlopen(endpoint, timeout=1.5) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except (urllib.error.URLError, TimeoutError, ValueError, OSError) as exc:
        return {"reachable": False, "url": url, "error": str(exc)}
    payload["reachable"] = True
    payload["url"] = url
    return payload


async def _gather_health() -> list[dict[str, Any]]:
    loop = asyncio.get_running_loop()
    tasks = [loop.run_in_executor(None, _fetch_health, url) for url in SYNC_URLS]
    return list(await asyncio.gather(*tasks))


def _critical_section() -> dict[str, Any] | None:
    """Última linha ENTER sem EXIT correspondente no resource.log."""
    if not RESOURCE_FILE.is_file():
        return None
    try:
        lines = RESOURCE_FILE.read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    open_holder: dict[str, Any] | None = None
    for line in lines:
        parts = line.split()
        if not parts:
            continue
        marker = parts[0]
        fields = dict(
            token.split("=", 1) for token in parts[1:] if "=" in token
        )
        if marker == "ENTER":
            open_holder = fields
        elif marker == "EXIT":
            open_holder = None
    return open_holder


def _store_view(
    events: list[dict[str, Any]],
    store_status: dict[str, str],
) -> list[dict[str, Any]]:
    """Versão de cada réplica + liveness combinada."""
    versions: dict[str, int] = {store_id: 0 for store_id in STORE_IDS}
    last_seen: dict[str, str] = {}
    for record in events:
        node = record.get("node_id")
        if node not in versions:
            continue
        version = record.get("version")
        if isinstance(version, int) and version > versions[node]:
            versions[node] = version
        last_seen[node] = str(record.get("timestamp", ""))
    view: list[dict[str, Any]] = []
    for store_id in STORE_IDS:
        view.append(
            {
                "store_id": store_id,
                "role": "PRIMARY" if store_id == "store-1" else "BACKUP",
                "version": versions[store_id],
                "status": store_status.get(store_id, "UNKNOWN"),
                "last_seen": last_seen.get(store_id, ""),
            }
        )
    return view


def _last_write_flow(events: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Reconstrói o fluxo W1..W5 da última escrita replicada."""
    order: list[str] = []
    by_request: dict[str, list[dict[str, Any]]] = {}
    for record in events:
        event = record.get("event")
        request_id = record.get("request_id")
        if not request_id or event not in {*WRITE_STAGES, "APPLY", "timeout"}:
            continue
        if request_id not in by_request:
            by_request[request_id] = []
            order.append(request_id)
        by_request[request_id].append(record)
    if not order:
        return None
    request_id = order[-1]
    records = by_request[request_id]
    reached = {stage: False for stage in WRITE_STAGES}
    final_status = "in-progress"
    version = 0
    for record in records:
        event = record.get("event")
        if event in reached:
            reached[event] = True
        if isinstance(record.get("version"), int) and record["version"] > version:
            version = record["version"]
        if event == "W5":
            final_status = str(record.get("status", final_status))
        elif event == "timeout" and final_status == "in-progress":
            final_status = "timeout"
    return {
        "request_id": request_id,
        "stages": [{"stage": s, "done": reached[s]} for s in WRITE_STAGES],
        "status": final_status,
        "version": version,
        "timestamp": str(records[-1].get("timestamp", "")),
    }


def _recent_faults(events: list[dict[str, Any]], limit: int = 8) -> list[dict[str, Any]]:
    faults = [
        {
            "timestamp": str(record.get("timestamp", "")),
            "node_id": record.get("node_id", ""),
            "event": record.get("event", ""),
            "status": record.get("status", ""),
            "stage": record.get("fail_stage", ""),
            "request_id": record.get("request_id", ""),
        }
        for record in events
        if record.get("event") in {"crash", "omission"}
    ]
    return faults[-limit:][::-1]


async def build_snapshot() -> dict[str, Any]:
    events = await asyncio.get_running_loop().run_in_executor(None, _read_events)
    health = await _gather_health()

    # Liveness dos Stores: consolida o store_status reportado por cada Sync.
    store_status: dict[str, str] = {}
    for node in health:
        reported = node.get("store_status")
        if isinstance(reported, dict):
            for store_id, status_value in reported.items():
                # DOWN de qualquer Sync prevalece; senão o "melhor" estado visto.
                current = store_status.get(store_id)
                if current == "DOWN" or status_value == "DOWN":
                    store_status[store_id] = "DOWN"
                elif current != "SUSPECT":
                    store_status[store_id] = str(status_value)

    syncs = [
        {
            "sync_id": node.get("sync_id", node.get("url", "?")),
            "reachable": node.get("reachable", False),
            "queue": node.get("queue", []),
            "store_pending": node.get("store_pending", 0),
        }
        for node in health
    ]

    return {
        "generated_at": datetime.now(UTC).isoformat(),
        "syncs": syncs,
        "critical_section": _critical_section(),
        "stores": _store_view(events, store_status),
        "last_write": _last_write_flow(events),
        "faults": _recent_faults(events),
    }


@app.get("/api/snapshot")
async def snapshot() -> dict[str, Any]:
    return await build_snapshot()


@app.get("/events")
async def events_stream() -> StreamingResponse:
    async def generator() -> Any:
        while True:
            snapshot_data = await build_snapshot()
            yield f"data: {json.dumps(snapshot_data, ensure_ascii=False)}\n\n"
            await asyncio.sleep(POLL_INTERVAL)

    return StreamingResponse(
        generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/health")
async def dashboard_health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/", response_class=HTMLResponse)
async def index() -> str:
    return INDEX_HTML


INDEX_HTML = """<!doctype html>
<html lang="pt-br">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>TP03 — Arquitetura ao vivo</title>
<style>
  :root { color-scheme: dark; }
  * { box-sizing: border-box; }
  body { margin:0; font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
         background:#0d1117; color:#e6edf3; }
  header { padding:16px 24px; border-bottom:1px solid #30363d;
           display:flex; justify-content:space-between; align-items:center; }
  header h1 { font-size:16px; margin:0; font-weight:600; }
  #ts { color:#7d8590; font-size:12px; }
  main { display:grid; grid-template-columns: repeat(auto-fit,minmax(320px,1fr));
         gap:16px; padding:20px; }
  section { background:#161b22; border:1px solid #30363d; border-radius:10px;
            padding:14px 16px; }
  section h2 { font-size:12px; text-transform:uppercase; letter-spacing:.08em;
               color:#7d8590; margin:0 0 12px; }
  .row { display:flex; justify-content:space-between; align-items:center;
         padding:6px 0; border-bottom:1px solid #21262d; font-size:13px; }
  .row:last-child { border-bottom:0; }
  .pill { padding:2px 8px; border-radius:999px; font-size:11px; font-weight:600; }
  .UP,.success { background:#1a7f37; color:#fff; }
  .SUSPECT,.timeout,.in-progress { background:#9e6a03; color:#fff; }
  .DOWN,.failed { background:#b62324; color:#fff; }
  .UNKNOWN { background:#30363d; color:#adbac7; }
  .queue { font-size:12px; color:#adbac7; word-break:break-all; }
  .badge { background:#21262d; border-radius:6px; padding:1px 6px; margin:0 2px;
           font-size:11px; }
  .stages { display:flex; gap:6px; flex-wrap:wrap; margin-top:6px; }
  .stage { flex:1; min-width:44px; text-align:center; padding:8px 4px;
           border-radius:6px; background:#21262d; color:#6e7681; font-size:12px;
           font-weight:600; border:1px solid #30363d; }
  .stage.done { background:#1a7f37; color:#fff; border-color:#2ea043; }
  .cs-holder { font-size:14px; }
  .cs-idle { color:#7d8590; }
  .fault { font-size:12px; padding:5px 0; border-bottom:1px solid #21262d;
           color:#f0883e; }
  .muted { color:#7d8590; font-size:12px; }
  .dot { height:8px; width:8px; border-radius:50%; display:inline-block;
         margin-right:6px; }
</style>
</head>
<body>
<header>
  <h1>TP03 · Replicação + Tolerância a Falhas · <span class="muted">ao vivo</span></h1>
  <span id="ts">conectando…</span>
</header>
<main>
  <section>
    <h2>Seção Crítica (recurso R)</h2>
    <div id="cs" class="cs-holder cs-idle">—</div>
  </section>
  <section>
    <h2>Última escrita (W1 → W5)</h2>
    <div id="write-meta" class="muted">sem escritas ainda</div>
    <div id="stages" class="stages"></div>
  </section>
  <section>
    <h2>Cluster Store (3 réplicas)</h2>
    <div id="stores"></div>
  </section>
  <section>
    <h2>Cluster Sync — filas de exclusão mútua</h2>
    <div id="syncs"></div>
  </section>
  <section>
    <h2>Falhas recentes</h2>
    <div id="faults"><div class="muted">nenhuma falha registrada</div></div>
  </section>
</main>
<script>
function pill(text){ return `<span class="pill ${text}">${text}</span>`; }

function render(s){
  document.getElementById('ts').textContent =
    'atualizado ' + new Date(s.generated_at).toLocaleTimeString('pt-BR');

  const cs = document.getElementById('cs');
  if (s.critical_section){
    const h = s.critical_section;
    cs.className = 'cs-holder';
    cs.innerHTML = `<span class="dot" style="background:#2ea043"></span>` +
      `<b>${h.sync||'?'}</b> · client ${h.client||'?'} · req ${h.request||'?'}`;
  } else {
    cs.className = 'cs-holder cs-idle';
    cs.textContent = 'livre — ninguém na seção crítica';
  }

  const w = s.last_write;
  const meta = document.getElementById('write-meta');
  const stages = document.getElementById('stages');
  if (w){
    meta.innerHTML = `req <b>${w.request_id}</b> · v${w.version} · ${pill(w.status)}`;
    stages.innerHTML = w.stages.map(st =>
      `<div class="stage ${st.done?'done':''}">${st.stage}</div>`).join('');
  } else {
    meta.textContent = 'sem escritas ainda';
    stages.innerHTML = '';
  }

  document.getElementById('stores').innerHTML = s.stores.map(st =>
    `<div class="row"><span><span class="dot" style="background:${
      st.status==='UP'?'#2ea043':st.status==='DOWN'?'#b62324':
      st.status==='SUSPECT'?'#d29922':'#6e7681'}"></span>${st.store_id}` +
    ` <span class="muted">${st.role}</span></span>` +
    `<span>v${st.version} ${pill(st.status)}</span></div>`).join('');

  document.getElementById('syncs').innerHTML = s.syncs.map(sy => {
    const q = (sy.queue||[]).map(x=>`<span class="badge">${x}</span>`).join('') ||
      '<span class="muted">vazia</span>';
    const state = sy.reachable ? '' : pill('DOWN');
    return `<div class="row"><span><b>${sy.sync_id}</b> ${state}</span></div>` +
      `<div class="queue">${q}</div>`;
  }).join('');

  const f = document.getElementById('faults');
  f.innerHTML = (s.faults && s.faults.length)
    ? s.faults.map(x=>`<div class="fault">${
        new Date(x.timestamp).toLocaleTimeString('pt-BR')} · ${x.node_id} · ` +
        `${x.event} (${x.status}) @${x.stage||'—'} · ${x.request_id}</div>`).join('')
    : '<div class="muted">nenhuma falha registrada</div>';
}

function connect(){
  const es = new EventSource('/events');
  es.onmessage = e => { try { render(JSON.parse(e.data)); } catch(_){} };
  es.onerror = () => { es.close(); setTimeout(connect, 2000); };
}
connect();
</script>
</body>
</html>"""


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=DASHBOARD_PORT)
