# Roteiro de execução e demonstração do TP03

Este roteiro foi pensado para a apresentação ao professor. Ele demonstra:

- os 5 clientes, os 5 nós do Cluster Sync e os 3 nós do Cluster Store;
- a exclusão mútua herdada do TP02;
- o Protocolo 1, com `store-1` como primário fixo;
- escritas que chegam diretamente ao primário e escritas encaminhadas por um
  backup (`W1` a `W5`);
- leituras locais em qualquer réplica (`R1` e `R2`);
- replicação, versões monotônicas e idempotência;
- a Opção 2 de falhas: Store ocioso, Store processando um pedido e Store com a
  responsabilidade de escrita.

Os diagramas usados para explicar os fluxos estão em
[`visualizacao.md`](visualizacao.md).

## 1. Resumo para explicar antes de executar

O trabalho implementa o **Protocolo 1: primário e backups fixos**:

- `store-1` é o primário fixo;
- `store-2` e `store-3` são backups;
- uma escrita pode chegar inicialmente a qualquer Store;
- se chegar a um backup, ele executa `W2` e encaminha ao primário;
- o primário só envia `W5 success` depois de receber `W4` dos dois backups;
- leituras são locais e podem ser feitas em qualquer réplica;
- mensagens duplicadas usam o mesmo `request_id` e não incrementam a versão;
- foi escolhida a **Opção 2**, com injeção de falha por queda ou omissão no
  Cluster Store.

Mosquitto transporta a coordenação `ACQUIRE/RELEASE` com QoS 2 e o protocolo do
Store com QoS 1. A idempotência persistente torna segura a repetição ocasionada
por QoS 1 ou por retry.

## 2. Preparar o PowerShell

Execute tudo a partir da raiz do projeto. As duas funções abaixo evitam que
variáveis de um cenário contaminem o seguinte.

> `Reset-Tp03State` usa `docker compose down -v`: ele apaga deliberadamente os
> três volumes persistentes do Store para que cada cenário comece na versão 0.

```powershell
function Reset-Tp03Env {
    $pattern = '^(MIN_REQUESTS|MAX_REQUESTS|STORE_TARGET|STORE_REQUEST_TIMEOUT_SECONDS|STORE_MAX_RETRIES|REPLICATION_TIMEOUT_SECONDS|STORE[123]_FAIL_.*)$'
    Get-ChildItem Env: |
        Where-Object { $_.Name -match $pattern } |
        ForEach-Object {
            Remove-Item -LiteralPath "Env:$($_.Name)" -ErrorAction SilentlyContinue
        }
}

function Reset-Tp03State {
    docker compose down -v --remove-orphans
    New-Item -ItemType Directory -Force shared | Out-Null
    New-Item -ItemType File -Force shared/resource.log | Out-Null
    Clear-Content shared/resource.log
    Get-ChildItem shared -Filter "store-events*.jsonl" -File |
        Remove-Item -Force -ErrorAction SilentlyContinue
}
```

Antes da apresentação, é recomendável provar que o código e a composição estão
válidos:

```powershell
python -m pip install -r requirements-dev.txt
python -m unittest discover -s tests -v
python -m ruff check .
python -m pyright
docker compose config --quiet
```

Resultado esperado: 36 testes aprovados, Ruff sem erros, Pyright sem erros e
`docker compose config --quiet` sem saída.

## 3. Demonstração normal completa

Para a apresentação, serão feitos 2 pedidos por cliente, totalizando 10
operações. O padrão do trabalho continua sendo de 10 a 50 pedidos por cliente;
o valor menor serve apenas para encurtar a demonstração.

### Terminal A — limpar e subir todo o ambiente

```powershell
Reset-Tp03Env
Reset-Tp03State

$env:MIN_REQUESTS = "2"
$env:MAX_REQUESTS = "2"

docker compose up --build -d
docker compose ps
```

Mostre em `docker compose ps`:

- `mosquitto`;
- `store-1`, `store-2` e `store-3`;
- `sync1` a `sync5`;
- `client1` a `client5`.

### Terminal B — acompanhar a execução

```powershell
docker compose logs -f --tail=100 `
    sync1 sync2 sync3 sync4 sync5 `
    store-1 store-2 store-3
```

Durante a execução, aponte:

- `ACQUIRE`, entrada na seção crítica, `EXIT` e `RELEASE`;
- eventos JSON de `W1`, `W2`, `W3`, `W4` e `W5`;
- `W5 success` somente depois dos reconhecimentos de `store-2` e `store-3`;
- `R1` e `R2` depois de cada escrita concluída.

Use `Ctrl+C` para parar apenas o acompanhamento dos logs. Os contêineres
continuam executando.

### Terminal A — esperar os clientes e validar

```powershell
docker compose wait client1 client2 client3 client4 client5
docker compose ps -a
docker compose logs client1 client2 client3 client4 client5
python scripts/validate_log.py
```

O que mostrar:

- os cinco clientes terminaram com código `0`;
- todos receberam `COMMITTED`;
- há 10 `ENTER` e 10 `EXIT`, sem sobreposição;
- há 10 `W5` de sucesso no primário;
- as versões finais dos três Stores são iguais a 10;
- o resultado geral do validador é `OK`.

### Exibir um fluxo W1–W5 real

A escolha aleatória faz algumas escritas chegarem primeiro a um backup. O
trecho abaixo escolhe uma operação concluída que teve `W2` e mostra toda a
sequência.

```powershell
$events = Get-ChildItem shared -Filter "store-events-*.jsonl" -File |
    Get-Content |
    ForEach-Object { $_ | ConvertFrom-Json }

$withW2 = $events |
    Where-Object { $_.event -eq "W2" -and $_.status -eq "forwarded" } |
    Select-Object -First 1

$events |
    Where-Object {
        $_.request_id -eq $withW2.request_id -and
        $_.event -in @("W1", "W2", "APPLY", "W3", "W4", "W5")
    } |
    Sort-Object timestamp |
    Format-Table timestamp, node_id, role, event, status, source, target, version -AutoSize
```

Na tabela, mostre `W1` no backup, `W2` para `store-1`, aplicação no primário,
`W3` nos dois backups, os dois `W4` aceitos e, por último, `W5 success`.

### Provar que qualquer réplica atende leitura local

```powershell
1..3 | ForEach-Object {
    Invoke-RestMethod "http://127.0.0.1:8001/store/read/store-$_"
} | Format-Table source_store_id, status, version, value -AutoSize
```

As três respostas devem ter a mesma versão final. O campo `source_store_id`
prova que cada réplica respondeu à sua própria leitura.

Se o professor quiser ver a persistência diretamente nos volumes:

```powershell
docker compose exec -T store-1 python -c "import json; print(json.dumps(json.load(open('/data/state.json')), indent=2))"
docker compose exec -T store-2 python -c "import json; print(json.dumps(json.load(open('/data/state.json')), indent=2))"
docker compose exec -T store-3 python -c "import json; print(json.dumps(json.load(open('/data/state.json')), indent=2))"
```

## 4. Demonstração de idempotência com retry

Este cenário faz o primário omitir uma única resposta `W5`. O Sync não recebe a
primeira resposta, repete `W1` com o mesmo `request_id` e recebe sucesso na
segunda tentativa. A versão permanece 1.

```powershell
Reset-Tp03Env
Reset-Tp03State

$env:STORE1_FAIL_MODE = "omit_send"
$env:STORE1_FAIL_STAGE = "before_w5"
$env:STORE1_FAIL_ONCE = "true"
$env:STORE_MAX_RETRIES = "1"
$env:STORE_REQUEST_TIMEOUT_SECONDS = "3"
$env:STORE_TARGET = "store-1"

docker compose up --build -d `
    mosquitto store-1 store-2 store-3 `
    sync1 sync2 sync3 sync4 sync5

$body = @{
    client_id = "client-demo"
    request_id = "retry-idempotente"
    timestamp = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
} | ConvertTo-Json -Compress

curl.exe -i -H "Content-Type: application/json" `
    --data $body http://127.0.0.1:8001/request

python scripts/validate_log.py
```

Resultado esperado: HTTP 200 `COMMITTED`, versão 1 e resultado geral `OK`.
Mostre a aplicação duplicada sem novo incremento:

```powershell
Get-ChildItem shared -Filter "store-events-*.jsonl" -File |
    Get-Content |
    ForEach-Object { $_ | ConvertFrom-Json } |
    Where-Object {
        $_.request_id -eq "sync1:retry-idempotente" -and
        $_.event -in @("W1", "APPLY", "omission", "W5")
    } |
    Sort-Object timestamp |
    Format-Table timestamp, node_id, event, status, version -AutoSize
```

Devem aparecer `APPLY applied` e depois `APPLY duplicate`, ambos na versão 1.

## 5. Opção 2.1 — Store falha sem pedido em andamento

`store-3` cai ocioso após 8 segundos. Depois da queda, uma escrita é enviada
diretamente a ele.

```powershell
Reset-Tp03Env
Reset-Tp03State

$env:STORE3_FAIL_MODE = "crash"
$env:STORE3_FAIL_STAGE = "idle"
$env:STORE3_FAIL_AFTER_COUNT = "8"
$env:STORE_TARGET = "store-3"
$env:STORE_REQUEST_TIMEOUT_SECONDS = "3"

docker compose up --build -d `
    mosquitto store-1 store-2 store-3 `
    sync1 sync2 sync3 sync4 sync5

Start-Sleep -Seconds 10
docker compose ps -a store-3

$body = @{
    client_id = "client-falha-ociosa"
    request_id = "falha-ociosa"
    timestamp = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
} | ConvertTo-Json -Compress

curl.exe -i -H "Content-Type: application/json" `
    --data $body http://127.0.0.1:8001/request

python scripts/validate_log.py
```

Resultado esperado:

- `store-3` aparece como `Exited (70)`;
- a API responde HTTP 504, nunca `COMMITTED`;
- mesmo com a falha, `ENTER` e `EXIT` continuam pareados;
- `SYNC_RELEASE` permite que a fila continue;
- o validador termina em `OK`; alertas de falha são evidência esperada, não
  violações de segurança.

## 6. Opção 2.2 — Store falha enquanto processa o pedido

Aqui `store-2` recebe `W3`, aplica a versão e cai antes de publicar `W4`.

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

$body = @{
    client_id = "client-falha-pedido"
    request_id = "falha-antes-w4"
    timestamp = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
} | ConvertTo-Json -Compress

curl.exe -i -H "Content-Type: application/json" `
    --data $body http://127.0.0.1:8001/request

docker compose ps -a store-2
python scripts/validate_log.py
```

Resultado esperado:

- `store-2` termina com código 70;
- o primário registra somente o `W4` de `store-3`;
- `W5` tem status `timeout`, nunca `success`;
- a API responde HTTP 504;
- o Sync executa `EXIT` e `RELEASE`;
- o validador apresenta uma operação parcial como `ALERTA` e termina em `OK`.

## 7. Opção 2.3 — Store falha com a responsabilidade de escrita

O primário aplica e persiste a nova versão, mas cai antes de enviar `W3`.
Não existe promoção automática de backup neste protocolo.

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

$body = @{
    client_id = "client-falha-primario"
    request_id = "falha-apos-escrita"
    timestamp = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
} | ConvertTo-Json -Compress

curl.exe -i -H "Content-Type: application/json" `
    --data $body http://127.0.0.1:8001/request

docker compose ps -a store-1
python scripts/validate_log.py
```

Resultado esperado:

- `store-1` termina com código 70;
- a escrita local do primário fica persistida;
- nenhum backup recebe `W3`;
- não existe `W5 success`;
- a API responde HTTP 504 e o Sync libera a seção crítica;
- o validador relata a atualização parcial como `ALERTA`, sem acusar violação
  de exclusão mútua.

Mesmo com o primário parado, os estados persistidos podem ser inspecionados:

```powershell
docker compose run --rm --no-deps --entrypoint python store-1 -c "import json; print(json.dumps(json.load(open('/data/state.json')), indent=2))"
docker compose run --rm --no-deps --entrypoint python store-2 -c "import json; print(json.dumps(json.load(open('/data/state.json')), indent=2))"
docker compose run --rm --no-deps --entrypoint python store-3 -c "import json; print(json.dumps(json.load(open('/data/state.json')), indent=2))"
```

O primário deve estar na versão 1 e os backups na versão 0. Isso evidencia que
uma atualização local sem `W5 success` não é apresentada ao cliente como
confirmada.

## 8. Encerrar

Para preservar os volumes da última demonstração:

```powershell
Reset-Tp03Env
docker compose down --remove-orphans
```

Para apagar também os volumes persistentes:

```powershell
Reset-Tp03Env
docker compose down -v --remove-orphans
```

## Checklist do que apontar ao professor

- [ ] 5 clientes ligados aos seus 5 Syncs.
- [ ] 3 Stores: um primário fixo e dois backups.
- [ ] Exclusão mútua sem sobreposição (`ENTER`/`EXIT`).
- [ ] Escrita direta e escrita via backup (`W2`).
- [ ] Dois `W4` antes de qualquer `W5 success`.
- [ ] Leituras locais `R1/R2` nas três réplicas.
- [ ] Mesma versão final e estado persistido nas três réplicas.
- [ ] Retry com o mesmo `request_id` e `APPLY duplicate` sem nova versão.
- [ ] Falha ociosa, falha durante pedido e falha do primário após escrita.
- [ ] Falhas retornam timeout, mas sempre liberam a seção crítica.
- [ ] Primário fixo: não há eleição, promoção ou quórum.
