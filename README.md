# TP03 — Cluster Sync e Store replicado com MQTT

Implementação do Trabalho Prático 3 de Sistemas Distribuídos. O projeto preserva
os cinco clientes e os cinco nós Sync do TP02 e substitui a espera simulada na
seção crítica por acesso real ao recurso `R` em um Cluster Store replicado.

Foi escolhido o **Protocolo 1: primário e backups fixos**:

- `store-1`: primário fixo;
- `store-2`: backup;
- `store-3`: backup.

Não há eleição, promoção automática, quórum nem confirmação parcial como
sucesso. Mosquitto continua sendo o único mecanismo de comunicação.

## Arquitetura

```text
5 clientes --HTTP--> 5 Syncs --MQTT/QoS 2--> fila distribuída ACQUIRE/RELEASE
                           |
                           +--MQTT/QoS 1--> store-1 (PRIMARY)
                           |                /             \
                           +-------------> store-2       store-3
                                         (BACKUP)       (BACKUP)
```

Cada cliente envia seus pedidos ao próprio Sync. Quando chega ao início da fila
do TP02, esse Sync escolhe aleatoriamente um dos três Stores para consumir `R`;
um novo sorteio ocorre a cada entrada na seção crítica. É possível fixar o
destino com `STORE_TARGET` para reproduzir cenários de teste.

Cada Store persiste sua cópia em `/data/state.json`, dentro de um volume Docker
individual. Os eventos JSONL ficam no mesmo volume e também são exportados, um
arquivo por processo, para `shared/store-events-*.jsonl`.

## Escrita W1–W5

1. **W1:** o Sync envia a escrita ao Store selecionado.
2. **W2:** se W1 chegou a um backup, ele a encaminha ao `store-1`.
3. O primário aplica localmente uma única vez e atribui versão monotônica.
4. **W3:** o primário replica a mesma versão para os dois backups.
5. **W4:** cada backup aplica de forma idempotente e confirma ao primário.
6. **W5:** somente após W4 de `store-2` **e** `store-3`, o primário responde
   `success` ao Sync.

Se um ACK não chegar, W5 contém `timeout`, a lista de ACKs recebidos e os backups
ausentes. O Sync nunca transforma esse resultado em sucesso; ele registra o
erro, executa `EXIT`, publica `RELEASE` e permite que a fila continue.

Retries reutilizam o mesmo `request_id`. Primário e backups persistem os IDs já
aplicados, portanto uma retransmissão não incrementa a versão.

## Leitura R1–R2

R1 pode ser enviado diretamente a qualquer Store. R2 é respondido com a cópia
local, sempre incluindo `value` e `version`. Uma réplica pode expor uma versão
anterior durante uma escrita incompleta, como previsto no enunciado.

Além da leitura automática depois de uma escrita normal, cada Sync oferece:

```powershell
Invoke-RestMethod http://127.0.0.1:8001/store/read/store-1
Invoke-RestMethod http://127.0.0.1:8001/store/read/store-2
Invoke-RestMethod http://127.0.0.1:8001/store/read/store-3
```

## Robustez adicional

Além do núcleo do protocolo, a arquitetura conta com três mecanismos de
tolerância a falhas e observabilidade:

- **Heartbeat/PING.** Cada Store publica periodicamente um sinal de vida em
  `store/heartbeat` (`HEARTBEAT_INTERVAL_SECONDS`, padrão 2s). Os Syncs mantêm
  o estado de cada réplica como `UP`, `SUSPECT` ou `DOWN` e deixam de rotear
  pedidos para um Store `DOWN`. Isso transforma a detecção implícita (timeout do
  pedido) em detecção de falha explícita. Uma omissão presa a um estágio
  (ex.: `before_w4`) não derruba o heartbeat — o nó está vivo, apenas aquela
  mensagem some; já `crash` e `omit_send` ociosos silenciam o PING e o nó é
  marcado `DOWN`.
- **Anti-entropia.** O primário reenvia periodicamente o último estado aplicado
  aos backups (`ANTI_ENTROPY_INTERVAL_SECONDS`, padrão 10s) como reparo
  idempotente (`repair=true`), sem participar do protocolo W1–W5 (não gera W4/W5).
  Fecha a janela em que um backup que perdeu um W3 permaneceria defasado até a
  próxima escrita. O reparo é suspenso enquanto há uma escrita em andamento,
  para não interferir no W3/W4 real.
- **Dashboard ao vivo.** O serviço `dashboard` expõe uma página (SSE) com a fila
  de exclusão mútua de cada Sync, o ocupante da seção crítica, o fluxo W1→W5 da
  última escrita, versão e liveness das três réplicas e as falhas injetadas
  recentes. É somente leitura: lê os logs de `shared/` e o `/health` dos Syncs.

## Hospedagem em VM única

A arquitetura inteira sobe numa VM Linux exposta por um único ponto público
(Caddy) com HTTPS + Basic Auth, atendendo ao pedido de hospedar a arquitetura e
não apenas demonstrá-la em localhost. O passo a passo completo está em
[`deploy/DEPLOY.md`](deploy/DEPLOY.md). Resumo:

```bash
cp .env.example .env   # preencher IP/nip.io, Basic Auth e credenciais MQTT
docker compose -f docker-compose.yml -f docker-compose.prod.yml up --build -d
```

O override de produção ([`docker-compose.prod.yml`](docker-compose.prod.yml))
adiciona Caddy e dashboard e troca o Mosquitto para o modo autenticado
([`mosquitto/mosquitto.prod.conf`](mosquitto/mosquitto.prod.conf),
`allow_anonymous false` + `password_file`), sem publicar a porta 1883 na
internet. Os nós leem `MQTT_USERNAME`/`MQTT_PASSWORD` do ambiente.

## Execução normal

Requer Docker com Compose e Python 3.11 ou superior para as ferramentas locais.

Para uma apresentação passo a passo, incluindo as evidências do protocolo,
idempotência e os três cenários da Opção 2 de falhas, consulte
[`ROTEIRO_DEMONSTRACAO.md`](ROTEIRO_DEMONSTRACAO.md).

```powershell
docker compose down -v --remove-orphans
New-Item -ItemType File -Force shared/resource.log | Out-Null
Clear-Content shared/resource.log
Get-ChildItem shared -Filter "store-events*.jsonl" -File |
    Remove-Item -ErrorAction SilentlyContinue

docker compose up --build
```

O comando pedido no enunciado, `docker compose up --build`, sobe Mosquitto, os
três Stores, os cinco Syncs e os cinco clientes. Em outro terminal, depois que os
clientes terminarem:

```powershell
python scripts/validate_log.py
docker compose ps -a
```

Para uma execução rápida e desacoplada do terminal:

```powershell
$env:MIN_REQUESTS = "1"
$env:MAX_REQUESTS = "1"
docker compose up --build -d
while ((docker compose ps --status running --services) -match "^client") {
    Start-Sleep -Seconds 1
}
python scripts/validate_log.py
```

O validador retorna `0` quando as propriedades estão corretas, `1` para violação
e `2` para arquivo ausente/ilegível. Em cenários injetados, parcialidade e
divergência esperadas aparecem como `ALERTA`, sem serem confundidas com W5 de
sucesso.

### Inspecionar as réplicas persistidas

```powershell
docker compose exec -T store-1 python -c "import json; print(json.dumps(json.load(open('/data/state.json')), indent=2))"
docker compose exec -T store-2 python -c "import json; print(json.dumps(json.load(open('/data/state.json')), indent=2))"
docker compose exec -T store-3 python -c "import json; print(json.dumps(json.load(open('/data/state.json')), indent=2))"
```

`docker compose down` preserva os volumes. Use `docker compose down -v` somente
quando quiser apagar o estado das três réplicas e começar uma demonstração limpa.

## Injeção de falhas — Opção 2

Falhas são desativadas por padrão e configuradas somente por ambiente:

| Variável | Valores/semântica |
| --- | --- |
| `STORE1_FAIL_MODE`, `STORE2_FAIL_MODE`, `STORE3_FAIL_MODE` | `none`, `crash`, `omit_receive`, `omit_send` |
| `STOREn_FAIL_STAGE` | `idle`, `on_request`, `after_primary_write`, `before_w3`, `before_w4`, `before_w5` |
| `STOREn_FAIL_AFTER_COUNT` | em `idle`, atraso em segundos; nos demais estágios, ocorrências ignoradas antes da falha |
| `STOREn_FAIL_REQUEST_ID` | restringe a falha a um request; vazio aceita qualquer um |
| `STOREn_FAIL_ONCE` | `true` falha uma vez; `false` omite sempre |

Stores usam `restart: "no"` para que um crash não seja imediatamente mascarado.
Antes de cada cenário, execute a limpeza mostrada em “Execução normal”.

### 1) Falha sem pedido em andamento

Este cenário sobe a infraestrutura sem clientes, derruba `store-3` ocioso após
8 segundos e envia o próximo W1 diretamente ao Store caído:

```powershell
$env:STORE3_FAIL_MODE = "crash"
$env:STORE3_FAIL_STAGE = "idle"
$env:STORE3_FAIL_AFTER_COUNT = "8"
$env:STORE_TARGET = "store-3"
$env:STORE_REQUEST_TIMEOUT_SECONDS = "3"

docker compose up -d mosquitto store-1 store-2 store-3 sync1 sync2 sync3 sync4 sync5
docker compose ps -a

$body = @{
    client_id = "manual-idle"
    request_id = "idle-failure-next-request"
    timestamp = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
} | ConvertTo-Json -Compress
curl.exe -i -H "Content-Type: application/json" --data $body http://127.0.0.1:8001/request
python scripts/validate_log.py
```

Resultado esperado: `store-3` termina com código 70, a API retorna HTTP 504,
`ENTER/EXIT` permanecem pareados e `SYNC_RELEASE` é registrado.

### 2) Falha enquanto o Store processa o pedido

Crash de backup depois de aplicar W3 e antes de enviar W4:

```powershell
$env:MIN_REQUESTS = "1"
$env:MAX_REQUESTS = "1"
$env:STORE2_FAIL_MODE = "crash"
$env:STORE2_FAIL_STAGE = "before_w4"
$env:STORE_REQUEST_TIMEOUT_SECONDS = "4"
docker compose up -d
```

Resultado esperado: `store-2` termina com código 70; o primário responde timeout,
nunca W5 success, e os Syncs continuam liberando a seção crítica.

Omissão de recebimento de W3, sem encerrar o backup:

```powershell
$env:STORE3_FAIL_MODE = "omit_receive"
$env:STORE3_FAIL_STAGE = "on_request"
$env:STORE3_FAIL_ONCE = "false"
docker compose up -d
```

### 3) Falha com responsabilidade de escrita

Crash do primário depois da escrita local e antes de W3–W5:

```powershell
$env:MIN_REQUESTS = "1"
$env:MAX_REQUESTS = "1"
$env:STORE1_FAIL_MODE = "crash"
$env:STORE1_FAIL_STAGE = "after_primary_write"
$env:STORE_REQUEST_TIMEOUT_SECONDS = "3"
docker compose up -d
```

Resultado esperado: `store-1` termina com código 70, a versão local parcial fica
persistida, os backups não são promovidos e todos os solicitantes encerram pelo
timeout.

### Omissão de W4 com recuperação na operação seguinte

```powershell
$env:MIN_REQUESTS = "2"
$env:MAX_REQUESTS = "2"
$env:STORE2_FAIL_MODE = "omit_send"
$env:STORE2_FAIL_STAGE = "before_w4"
$env:STORE2_FAIL_ONCE = "true"
docker compose up -d
```

A primeira operação recebe timeout e a segunda progride. O cliente afetado
termina com código 1 de propósito, pois uma de suas requisições não foi
confirmada; isso não significa travamento do Sync.

Remova variáveis de falha antes de voltar ao cenário normal:

```powershell
Get-ChildItem Env:STORE1_FAIL_*, Env:STORE2_FAIL_*, Env:STORE3_FAIL_* |
    Remove-Item
Remove-Item Env:STORE_TARGET -ErrorAction SilentlyContinue
Remove-Item Env:STORE_REQUEST_TIMEOUT_SECONDS -ErrorAction SilentlyContinue
```

## Testes e qualidade

```powershell
python -m pip install -r requirements-dev.txt
python -m unittest discover -s tests -v
python -m ruff check .
python -m pyright
docker compose config --quiet
docker compose -f docker-compose.yml -f docker-compose.prod.yml config --quiet
```

Os testes cobrem caminho direto e W2, W4 dos dois backups antes de W5, leitura
local nos três nós, idempotência persistente, timeout do Sync, liberação da seção
crítica, crash/omissão de primário e backup e regras do validador.

## Variáveis principais

| Variável | Padrão | Uso |
| --- | --- | --- |
| `STORE_TARGET` | `random` | `random`, `round-robin` ou Store fixo |
| `STORE_REQUEST_TIMEOUT_SECONDS` | `5` | espera do Sync por R2/W5 |
| `STORE_MAX_RETRIES` | `0` | retries com o mesmo `request_id` |
| `STORE_READ_AFTER_WRITE` | `true` | leitura R1/R2 após W5 normal |
| `REPLICATION_TIMEOUT_SECONDS` | `2` | espera do primário pelos W4 |
| `MQTT_OPERATION_TIMEOUT` | `5` | publicação MQTT |
| `MIN_REQUESTS` / `MAX_REQUESTS` | `10` / `50` | carga de cada cliente |
| `QUEUE_WAIT_TIMEOUT` | `180` | espera do Sync pela seção crítica |
| `HEARTBEAT_INTERVAL_SECONDS` | `2` | intervalo do PING de liveness do Store |
| `ANTI_ENTROPY_INTERVAL_SECONDS` | `10` | reparo periódico do primário (0 desliga) |
| `MQTT_USERNAME` / `MQTT_PASSWORD` | vazio | autenticação MQTT (produção) |

### Variáveis exclusivas do deploy hospedado (`.env`)

| Variável | Uso |
| --- | --- |
| `CADDY_SITE_ADDRESS` | domínio/host público (ex.: `SEU.IP.nip.io`) ou `:80` |
| `CADDY_BASICAUTH_USER` / `CADDY_BASICAUTH_HASH` | Basic Auth do ponto público |

## Limitações e decisões para confirmar com o professor

- O primário é deliberadamente fixo. Se `store-1` cair, escritas falham até
  intervenção externa; backups continuam atendendo leituras locais.
- O reparo por anti-entropia reconcilia backups defasados mesmo sem novas
  escritas, mas depende do primário estar vivo (é unidirecional primário→backup).
- Mosquitto é um ponto único de falha, herdado da arquitetura do TP02 e fora da
  opção de falha escolhida. Na versão hospedada ele passa a exigir autenticação e
  não é exposto na internet; um broker gerenciado com cluster (HiveMQ/EMQX)
  eliminaria o SPOF, se o professor quiser evoluir nessa direção.
- O Store usa MQTT QoS 1 com idempotência persistente; a coordenação Sync mantém
  QoS 2. Entrega duplicada não implica aplicação duplicada.
