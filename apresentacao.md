## Roteiro de execução (ao vivo)

Execute os comandos abaixo a partir da raiz do projeto. O roteiro começa com
uma execução normal e depois demonstra os três cenários de falha da Opção 2.

> A função `Reset-Tp03State` usa `docker compose down -v` e apaga os volumes
> persistentes dos Stores. Isso é intencional para que cada demonstração comece
> na versão 0.

### Preparação

```powershell
# Remove variáveis deixadas pelo cenário anterior.
function Reset-Tp03Env {
    $pattern = '^(MIN_REQUESTS|MAX_REQUESTS|STORE_TARGET|STORE_REQUEST_TIMEOUT_SECONDS|STORE_MAX_RETRIES|REPLICATION_TIMEOUT_SECONDS|STORE[123]_FAIL_.*)$'

    Get-ChildItem Env: |
        Where-Object { $_.Name -match $pattern } |
        ForEach-Object {
            Remove-Item -LiteralPath "Env:$($_.Name)" `
                -ErrorAction SilentlyContinue
        }
}

# Derruba os containers, apaga os volumes e limpa os logs.
function Reset-Tp03State {
    docker compose down -v --remove-orphans

    New-Item -ItemType Directory -Force shared | Out-Null
    New-Item -ItemType File -Force shared/resource.log | Out-Null
    Clear-Content shared/resource.log

    Get-ChildItem shared -Filter "store-events*.jsonl" -File |
        Remove-Item -Force -ErrorAction SilentlyContinue
}

# Envia um pedido manual ao sync1 e exibe a resposta HTTP.
function Send-Tp03Request {
    param(
        [Parameter(Mandatory)]
        [string] $ClientId,

        [Parameter(Mandatory)]
        [string] $RequestId
    )

    $body = @{
        client_id = $ClientId
        request_id = $RequestId
        timestamp = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
    } | ConvertTo-Json -Compress

    curl.exe -i -H "Content-Type: application/json" `
        --data $body http://127.0.0.1:8001/request
}
```

### 1. Execução normal

```powershell
# 1.1 Limpar ambiente, volumes e logs
Reset-Tp03Env
Reset-Tp03State

# Dois pedidos por cliente deixam a demonstração rápida: 10 pedidos no total.
# Sem essas variáveis, o padrão continua sendo de 10 a 50 por cliente.
$env:MIN_REQUESTS = "2"
$env:MAX_REQUESTS = "2"

# 1.2 Subir Mosquitto, 3 Stores, 5 Syncs e 5 clientes
docker compose up --build -d
docker compose ps

# 1.3 Esperar os cinco clientes terminarem
docker compose wait client1 client2 client3 client4 client5

# 1.4 Conferir os códigos de saída e as confirmações COMMITTED
docker compose ps -a
docker compose logs client1 client2 client3 client4 client5

# 1.5 Validar exclusão mútua, W1-W5, replicação e idempotência
python scripts/validate_log.py
```

Resultado esperado:

- os cinco clientes encerram com código `0`;
- há 10 `ENTER` e 10 `EXIT`, sem sobreposição;
- há 10 W5 de sucesso;
- as três réplicas terminam com a mesma versão, igual a 10;
- o validador apresenta `Resultado geral: OK`.

Em outro terminal, enquanto os clientes executam, os protocolos podem ser
acompanhados ao vivo:

```powershell
# ACQUIRE/RELEASE, entrada/saída da seção crítica e W1-W5/R1-R2
docker compose logs -f --tail=100 `
    sync1 sync2 sync3 sync4 sync5 `
    store-1 store-2 store-3

# Pedidos e respostas dos clientes
docker compose logs -f --tail=100 `
    client1 client2 client3 client4 client5
```

Use `Ctrl+C` para parar apenas o acompanhamento. Os containers continuam
executando.

Para provar que cada pedido sorteou um Store, agrupe os eventos W1 produzidos
pelos Syncs:

```powershell
Get-ChildItem shared -Filter "store-events-sync*.jsonl" -File |
    Get-Content |
    ForEach-Object { $_ | ConvertFrom-Json } |
    Where-Object { $_.event -eq "W1" -and $_.attempt -eq 1 } |
    Group-Object target |
    Select-Object Name, Count |
    Format-Table -AutoSize
```

Os totais variam a cada execução e podem repetir um Store, pois cada pedido faz
um sorteio independente.

Para demonstrar que qualquer réplica atende R1–R2 localmente:

```powershell
1..3 | ForEach-Object {
    Invoke-RestMethod "http://127.0.0.1:8001/store/read/store-$_"
} | Format-Table source_store_id, status, version, value -AutoSize
```

As três respostas devem mostrar `status=success`, o respectivo
`source_store_id` e a mesma versão final.

### 2. Falha sem pedido em andamento

Neste cenário, `store-3` cai ocioso. O pedido seguinte é direcionado ao Store
indisponível.

```powershell
# 2.1 Começar na versão 0 e sem variáveis do cenário normal
Reset-Tp03Env
Reset-Tp03State

$env:STORE3_FAIL_MODE = "crash"
$env:STORE3_FAIL_STAGE = "idle"
$env:STORE3_FAIL_AFTER_COUNT = "8"
$env:STORE_TARGET = "store-3"
$env:STORE_REQUEST_TIMEOUT_SECONDS = "3"

# Não iniciar os clientes automáticos neste cenário
docker compose up --build -d `
    mosquitto store-1 store-2 store-3 `
    sync1 sync2 sync3 sync4 sync5

# Esperar a queda ociosa e confirmar o código de saída
Start-Sleep -Seconds 10
docker compose ps -a store-3

# A próxima operação detecta que o Store não responde
Send-Tp03Request `
    -ClientId "client-falha-ociosa" `
    -RequestId "falha-ociosa"

python scripts/validate_log.py
```

Resultado esperado:

- `store-3` termina com código `70`;
- a API retorna HTTP `504`, nunca `COMMITTED`;
- `ENTER` e `EXIT` ficam pareados;
- o Sync registra `SYNC_RELEASE`;
- o validador termina com `Resultado geral: OK`.

### 3. Falha enquanto o Store processa o pedido

Aqui `store-2` recebe W3, aplica a atualização e cai antes de enviar W4 ao
primário.

```powershell
Reset-Tp03Env
Reset-Tp03State

$env:STORE2_FAIL_MODE = "crash"
$env:STORE2_FAIL_STAGE = "before_w4"
$env:STORE_TARGET = "store-1"
$env:STORE_REQUEST_TIMEOUT_SECONDS = "4"

docker compose up --build -d `
    mosquitto store-1 store-2 store-3 `
    sync1 sync2 sync3 sync4 sync5

Send-Tp03Request `
    -ClientId "client-falha-pedido" `
    -RequestId "falha-antes-w4"

docker compose ps -a store-2
python scripts/validate_log.py
```

Resultado esperado:

- `store-2` termina com código `70`;
- o primário recebe apenas o W4 de `store-3`;
- W5 tem `status=timeout`, nunca `success`;
- a API retorna HTTP `504`;
- o Sync executa `EXIT` e `RELEASE`;
- a operação parcial aparece como `ALERTA`, mas o resultado geral é `OK`.

### 4. Falha do Store responsável pela escrita

O primário aplica e persiste a versão local, mas cai antes de enviar W3 aos
backups. Como o protocolo usa primário fixo, não ocorre promoção automática.

```powershell
Reset-Tp03Env
Reset-Tp03State

$env:STORE1_FAIL_MODE = "crash"
$env:STORE1_FAIL_STAGE = "after_primary_write"
$env:STORE_TARGET = "store-1"
$env:STORE_REQUEST_TIMEOUT_SECONDS = "3"

docker compose up --build -d `
    mosquitto store-1 store-2 store-3 `
    sync1 sync2 sync3 sync4 sync5

Send-Tp03Request `
    -ClientId "client-falha-primario" `
    -RequestId "falha-apos-escrita"

docker compose ps -a store-1
python scripts/validate_log.py
```

Resultado esperado:

- `store-1` termina com código `70`;
- somente o primário fica na versão 1;
- os backups permanecem na versão 0 porque não recebem W3;
- não existe W5 de sucesso;
- a API retorna HTTP `504` e o Sync libera a seção crítica;
- o validador registra a atualização parcial como `ALERTA` e termina em `OK`.

### 5. Encerrar a apresentação

```powershell
Reset-Tp03Env

# Preserva os volumes do último cenário
docker compose down --remove-orphans

# Use esta alternativa se também quiser apagar os volumes
# docker compose down -v --remove-orphans
```

O roteiro expandido, incluindo idempotência por retry e comandos para
inspecionar os arquivos persistidos, está em
[`ROTEIRO_DEMONSTRACAO.md`](ROTEIRO_DEMONSTRACAO.md).

---

## Explicação do Passo 4 — Código Correlacionado

O Passo 4 consiste em **substituir o `time.sleep` simulado do TP02 por uma
operação real no Cluster Store**. Cada pedido HTTP de um cliente gera uma nova
execução de `request_access()` e, portanto, um novo sorteio do Store que
receberá a operação.

---

### 1. Pedido do cliente, acesso à fila e escolha aleatória do Store

**`sync/sync_node.py:713-756`** — endpoint `POST /request`:

```python
713: @app.post("/request")
714: def request_access(request: ClientRequest) -> dict[str, object]:
```

O Sync publica `ACQUIRE` e espera o pedido chegar ao início da fila distribuída:

```python
727:     try:
728:         publish_message(acquire_message)
...
735:     if not wait_until_queue_head(item_key):
```

Depois que obtém a permissão, ele cria o identificador da operação no Store e
escolhe o destino:

```python
755:     store_request_id = f"{SYNC_ID}:{request.request_id}"
756:     target_store_id = next_store_target()
```

Como `request_access()` é chamado novamente para **cada pedido do cliente**, a
linha 756 também é executada novamente para cada pedido. Assim, cada operação
faz um sorteio independente.

A função `next_store_target()` (**linhas 509-520**) usa `random.choice()`:

```python
509: def next_store_target() -> str:
...
513:     if STORE_TARGET == "random":
514:         return random.choice(STORE_IDS)
```

`STORE_IDS` contém `store-1`, `store-2` e `store-3`, e `STORE_TARGET` usa
`random` por padrão (**linhas 82-83**). Pedidos consecutivos podem sortear o
mesmo Store; isso é normal em uma escolha aleatória.

Para demonstrações de falha, `STORE_TARGET` ainda pode fixar `store-1`,
`store-2` ou `store-3`. A opção `round-robin` também foi preservada, mas não é o
comportamento padrão.

> O sorteio ocorre uma vez por pedido, fora do laço de retry. Se o mesmo pedido
> precisar ser reenviado, ele mantém o Store sorteado e o mesmo `request_id`,
> preservando a idempotência.

---

### 2. Entrada na seção crítica e publicação de W1 via MQTT

Depois do sorteio, o Sync registra a entrada na seção crítica:

```python
768:         log(
769:             f"ENTRANDO NA SEÇÃO CRÍTICA request={request.request_id}",
...
772:         write_resource_line(enter_line)
```

Em seguida, chama `write_to_store()` com o destino sorteado
(**linhas 773-778**):

```python
773:         try:
774:             store_response = write_to_store(
775:                 request_id=store_request_id,
776:                 client_id=request.client_id,
777:                 target_store_id=target_store_id,
778:             )
```

Dentro de `write_to_store()` (**linhas 541-618**):

1. monta a mensagem W1 com `request_id`, `operation: "write"`, `key: "R"`,
   `value`, `version: 0` e `target_store_id` (**linhas 555-566**);
2. registra o evento W1 (**linhas 567-575**);
3. chama `wait_for_store_response()` usando o tópico
   `store/request/{target_store_id}` (**linhas 576-581**).

```python
576:         try:
577:             response = wait_for_store_response(
578:                 request_id,
579:                 f"store/request/{target_store_id}",
580:                 message,
581:             )
```

`wait_for_store_response()` chama `publish_store_message()` (**linha 532**).
Essa função publica a mensagem no Mosquitto com **QoS 1**
(**linhas 328-337**):

```python
328: def publish_store_message(topic: str, message: dict[str, object]) -> None:
...
332:     result = mqtt_client.publish(topic, payload, qos=1)
```

---

### 3. Espera pela confirmação W5

Depois de publicar W1, `wait_for_store_response()` aguarda a resposta usando um
`threading.Event` (**linhas 523-538**):

```python
532:         publish_store_message(topic, message)
533:         if not pending.event.wait(timeout=STORE_REQUEST_TIMEOUT):
534:             return None
535:         return pending.response
```

O evento é liberado quando:

- o primário conclui W1–W5 e publica W5 no tópico
  `store/response/{SYNC_ID}`, definido na **linha 89**;
- o callback `on_message()` recebe e correlaciona a resposta pelo `request_id`
  (**linhas 382-403**);
- o callback armazena a resposta e executa `pending.event.set()`
  (**linhas 389-393**).

```python
389:         with store_pending_lock:
390:             pending = store_pending.get(response["request_id"])
391:             if pending is not None:
392:                 pending.response = response
393:                 pending.event.set()
```

Se W5 chegar com `status: "success"`, a escrita retorna com sucesso
(**linhas 585-593**). Se o timeout expirar, `write_to_store()` pode repetir W1
até `STORE_MAX_RETRIES` vezes (**linhas 555-615**).

O timeout padrão é de 5 segundos e pode ser alterado por
`STORE_REQUEST_TIMEOUT_SECONDS`. Todos os retries do pedido reutilizam o mesmo
`request_id` e o mesmo `target_store_id`.

---

### 4. Leitura opcional R1–R2

Depois de W5 com sucesso, o Sync pode ler a cópia local do mesmo Store que
recebeu W1 (**linhas 779-783**):

```python
779:             if STORE_READ_AFTER_WRITE:
780:                 read_response = read_from_store(
781:                     target_store_id=target_store_id,
782:                     request_id=f"{store_request_id}:read",
783:                 )
```

Essa leitura demonstra R1–R2 e vem habilitada por padrão por
`STORE_READ_AFTER_WRITE=true`.

---

### 5. Saída e liberação garantidas mesmo em falha

O bloco `finally` interno garante o registro de `EXIT` depois que o acesso ao
Store termina, seja por sucesso ou por erro (**linhas 784-789**):

```python
784:         finally:
785:             write_resource_line(exit_line)
786:             log(
787:                 f"SAINDO DA SEÇÃO CRÍTICA request={request.request_id}",
```

O bloco `finally` externo sempre tenta publicar `RELEASE` na fila MQTT
(**linhas 793-806**):

```python
793:     finally:
794:         try:
795:             publish_message(release_message)
```

Portanto, uma falha ou timeout no Cluster Store não mantém a seção crítica
ocupada indefinidamente. Em caso de timeout do Store, o cliente recebe HTTP
504; em uma execução concluída, recebe `COMMITTED`, incluindo o Store sorteado
no campo `store_target` (**linhas 825-837**).

---

### Fluxo resumido — TP02 para TP03

```text
TP02:
  ACQUIRE → ENTER → time.sleep(random(0.2, 1.0)) → EXIT → RELEASE

TP03, para cada pedido do cliente:
  ACQUIRE
    → espera chegar ao início da fila
    → sorteia um Store
    → ENTER
    → W1 → W2, se necessário → W3 → W4 → W5
    → R1 → R2, se habilitado
    → EXIT
    → RELEASE
    → COMMITTED
```

### Referência rápida

| Ação | Linha(s) | Função |
| --- | --- | --- |
| Receber cada pedido HTTP | 713-714 | `request_access()` |
| Publicar ACQUIRE | 727-728 | `publish_message()` |
| Esperar acesso à fila | 735 | `wait_until_queue_head()` |
| Sortear Store para o pedido | 756 | `next_store_target()` |
| Executar escolha aleatória | 513-514 | `random.choice(STORE_IDS)` |
| Entrar na seção crítica | 768-772 | `request_access()` |
| Montar e registrar W1 | 555-575 | `write_to_store()` |
| Publicar W1 no MQTT/QoS 1 | 532 e 328-337 | `publish_store_message()` |
| Esperar W5 | 533-535 | `threading.Event.wait()` |
| Receber e correlacionar W5 | 382-403 | `on_message()` |
| Repetir de forma idempotente | 555-615 | laço de `write_to_store()` |
| Fazer leitura R1–R2 | 779-783 | `read_from_store()` |
| Sair da seção crítica | 784-789 | `write_resource_line()` |
| Liberar a fila MQTT | 793-806 | `publish_message(release_message)` |
| Retornar Store escolhido | 825-837 | resposta `COMMITTED` |
