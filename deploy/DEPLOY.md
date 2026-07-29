# Deploy em VM única (arquitetura hospedada)

Sobe **toda** a arquitetura (Mosquitto + 3 Stores + 5 Syncs + clientes + dashboard)
numa VM Linux, exposta na internet por um **único ponto público** (Caddy) com
**HTTPS + Basic Auth**. O professor acessa uma URL — ninguém precisa reproduzir
localhost.

```
Internet ──▶ Caddy (443/HTTPS + Basic Auth) ──┬──▶ dashboard (SSE, só leitura)
                                              └──▶ sync1 (POST /api/request)
   [ rede interna syncnet, sem portas públicas ]
   Mosquitto(auth) · store-1/2/3 · sync1..5 · client1..5
```

## Pré-requisitos
- VM Ubuntu 22.04+, 1 vCPU, 1–2 GB RAM.
- Firewall/Security Group liberando **entrada nas portas 80 e 443**.
  **NÃO** abra 1883 nem 8001–8005.
- IP público anotado.

## Passo 1 — Instalar Docker
```bash
curl -fsSL https://get.docker.com | sh && sudo usermod -aG docker $USER && newgrp docker
```

## Passo 2 — Clonar o projeto
```bash
git clone https://github.com/ThallesFelipe/tp03-mosquitto-sync.git
cd tp03-mosquitto-sync
git checkout feat/hospedagem-robustez
```

## Passo 3 — Configurar segredos (`.env`)
Gere o hash do Basic Auth do dashboard:
```bash
docker run --rm caddy:2.8 caddy hash-password --plaintext "SENHA_DO_PROFESSOR"
```
Crie e edite o `.env`:
```bash
cp .env.example .env && nano .env
```
Preencha:
- `CADDY_SITE_ADDRESS` → `SEU.IP.PUBLICO.nip.io` (ex.: `203.0.113.10.nip.io`).
  O `nip.io` resolve para o IP sem precisar comprar domínio e o Caddy emite
  certificado HTTPS válido. Só tem IP e não quer HTTPS? Use `:80`.
- `CADDY_BASICAUTH_USER` / `CADDY_BASICAUTH_HASH` → usuário e o hash gerado.
  **Dobre cada `$` do hash para `$$`** — o Compose (>= v2.24) interpola o
  `env_file` e trataria `$2a`, `$14`, `$U`... como variáveis (WARN
  "variable is not set" + hash corrompido). Ex.: hash `$2a$14$U/Xa...` vira
  `$$2a$$14$$U/Xa...`.
- `MQTT_USERNAME` / `MQTT_PASSWORD` → credenciais do broker (evite `$`).

## Passo 4 — Gerar o arquivo de senha do broker
```bash
source .env
docker run --rm -v "$PWD/mosquitto:/work" eclipse-mosquitto:2 \
  sh -c "mosquitto_passwd -b -c /work/passwd '$MQTT_USERNAME' '$MQTT_PASSWORD'"
sudo chmod 0644 mosquitto/passwd
```
> `sudo`: o `mosquitto_passwd` roda como root dentro do container, então o
> arquivo nasce dono `root` e um `chmod` sem sudo falha com
> `Operation not permitted`.
> `0644` (não `0700`): o conteúdo é só um hash bcrypt e o usuário `mosquitto`
> (uid 1883) dentro do container precisa conseguir ler o arquivo. Com `0700`
> (dono = root) o broker não sobe.

## Passo 5 — Subir tudo
```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml up --build -d
```
Conferir:
```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml ps
```

## Passo 6 — Acessar
- Dashboard: `https://SEU.IP.PUBLICO.nip.io/` (ou `http://SEU_IP/` se usou `:80`).
  Autentique com o Basic Auth. O primeiro acesso HTTPS via nip.io leva ~10–30s
  enquanto o Caddy emite o certificado; se der erro de TLS, aguarde e recarregue.
- Disparar um pedido de exclusão mútua pelo proxy:
  ```bash
  curl -u professor:SENHA -X POST https://SEU.IP.PUBLICO.nip.io/sync/request \
    -H 'content-type: application/json' \
    -d '{"client_id":"externo","request_id":"req-1","timestamp":1}'
  ```
- Ver o estado bruto da arquitetura (JSON do dashboard):
  ```bash
  curl -u professor:SENHA https://SEU.IP.PUBLICO.nip.io/api/snapshot
  ```

## Validar exclusão mútua e protocolo (linha de comando)
```bash
python3 scripts/validate_log.py
```

## Demonstrar falha do Store (Opção 2)
Defina no `.env` antes do `up` (ex.: crash do backup store-2 antes do W4):
```
STORE2_FAIL_MODE=crash
STORE2_FAIL_STAGE=before_w4
```
Observe no dashboard: heartbeat de store-2 some → marcado DOWN; o primário
sofre timeout de ACK e responde `timeout` (nunca `success` falso); a
anti-entropia reconcilia o backup quando ele volta.

## Solução de problemas
- **Não abre de fora, mas `curl -I http://localhost` responde na VM** → firewall.
  Reveja as regras de entrada 80/443 (e, em algumas nuvens, o iptables do host).
- **Nem localhost responde** → é container. Veja os logs:
  ```bash
  docker compose -f docker-compose.yml -f docker-compose.prod.yml logs --tail=80
  ```
- **Mosquitto `unhealthy` / `dependency failed to start`** → o broker sobe mas
  o healthcheck falha. Causas: (a) `mosquitto/passwd` ausente ou não legível —
  confira que existe e está `0644`; (b) credenciais do healthcheck divergentes —
  `MQTT_USERNAME`/`MQTT_PASSWORD` no `.env` têm de bater com o que gerou o
  `passwd`. Logs só do broker:
  ```bash
  docker compose -f docker-compose.yml -f docker-compose.prod.yml logs mosquitto
  ```
