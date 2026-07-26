## Papel e contexto

Você é um engenheiro de software sênior, especialista em Sistemas Distribuídos, MQTT, replicação de dados, tolerância a falhas e testes de integração.

Trabalhe sobre o repositório existente **`tp02-mosquitto-sync`**, que já implementa o TP02 com:

- 5 clientes;
- 5 elementos do **Cluster Sync**;
- exclusão mútua/seção crítica;
- comunicação baseada no Mosquitto/MQTT;
- uma espera simulada de `0.2` a `1.0` segundo dentro da seção crítica para representar o acesso ao recurso compartilhado `R`.

O objetivo do **TP03** é substituir essa simulação por acesso real a um **Cluster Store com 3 nós**, adicionando replicação de dados e tratamento de falhas por queda ou omissão.

Preserve a arquitetura, os padrões de código e os comportamentos corretos do TP02. Não reescreva o projeto do zero e não introduza middleware adicional, banco externo, framework de consenso ou dependência sem necessidade. O Mosquitto já existente deve continuar sendo o mecanismo de comunicação do projeto.

---

## Decisões obrigatórias do trabalho

### Protocolo escolhido: Protocolo 1 - primário e backup fixo

O Cluster Store terá exatamente 3 nós:

- `store-1`: `ROLE=PRIMARY`;
- `store-2`: `ROLE=BACKUP`;
- `store-3`: `ROLE=BACKUP`.

O primário é fixo. **Não implemente eleição de líder nem promoção automática de backup**, pois isso mudaria o protocolo escolhido.

### Opção de falha escolhida: Opção 2 - falha em elemento do Cluster Store

Devem ser demonstradas falhas por:

- **queda/crash**;
- **omissão de recebimento**;
- **omissão de envio**.

Cubra explicitamente os três momentos do enunciado:

1. elemento do Cluster Store falha sem haver pedido do Cluster Sync;
2. elemento do Cluster Store falha enquanto processa um pedido do Cluster Sync;
3. elemento do Cluster Store falha quando possui a permissão/responsabilidade de escrita, isto é, durante o fluxo de escrita do primário.

O sistema não pode ficar bloqueado indefinidamente em nenhum desses cenários.

---

## Regra central: implemente o fluxo W1-W5 corretamente

O enunciado permite que um elemento do Cluster Sync acesse qualquer um dos três elementos do Cluster Store. Portanto, não assuma que `W1` sempre chega diretamente ao primário.

### Escrita

Implemente o fluxo abaixo:

1. **W1 - requisição de escrita:** ao entrar na seção crítica, o Cluster Sync envia uma requisição de escrita a um nó do Cluster Store. Preserve a estratégia já existente no projeto para escolher o destino; caso não exista, escolha um dos três nós de forma determinística ou configurável e documente a decisão.
2. **W2 - encaminhamento ao primário:** se o nó que recebeu `W1` for um backup, ele encaminha a requisição ao primário fixo. Se `W1` chegar diretamente ao primário, o processamento começa nele sem encaminhamento desnecessário.
3. O primário valida a requisição e atualiza sua cópia local do item.
4. **W3 - replicação:** o primário envia a atualização para os dois backups.
5. Cada backup aplica a atualização localmente de forma idempotente.
6. **W4 - ACK de atualização:** cada backup envia sua confirmação ao primário.
7. O primário aguarda os ACKs dos dois backups até o timeout configurado.
8. **W5 - escrita concluída:** somente depois de receber os dois ACKs, o primário responde ao Cluster Sync informando sucesso.

Não envie `W5` de sucesso se algum backup não confirmou a atualização. Em caso de timeout, responda com erro explícito ou status de timeout e registre quais réplicas confirmaram.

### Leitura

Implemente o fluxo:

1. **R1:** qualquer elemento do Cluster Sync pode solicitar leitura diretamente a qualquer nó do Cluster Store;
2. **R2:** o nó consultado responde usando sua cópia local, incluindo o valor e sua versão.

Uma leitura em backup pode retornar uma versão anterior enquanto uma escrita não foi concluída. Não esconda essa condição: inclua a versão na resposta e nos logs.

---

## Identificação, idempotência e formato das mensagens

Toda operação deve possuir pelo menos:

```json
{
  "request_id": "identificador-global-unico",
  "operation": "read|write|replicate|ack",
  "key": "R",
  "value": "valor-da-operacao",
  "version": 1,
  "origin_sync_id": "sync-1",
  "target_store_id": "store-2",
  "timestamp": "ISO-8601"
}
```

Adapte os nomes ao padrão existente no repositório, mas preserve estes conceitos:

- `request_id`/`correlation_id` para correlacionar W1-W5 e R1-R2;
- versão monotônica do item;
- identificação do nó de origem e destino;
- status explícito (`success`, `timeout`, `failed`, `duplicate`, etc.);
- processamento idempotente para que retries não apliquem a mesma escrita duas vezes.

Não confie apenas na ordem de chegada das mensagens MQTT.

---

## Persistência local do Cluster Store

Cada nó do Cluster Store deve manter sua própria cópia de `R` em armazenamento local simples e inspecionável, por exemplo JSON ou JSONL em volume Docker.

Cada registro deve guardar, no mínimo:

- chave;
- valor;
- versão;
- último `request_id` aplicado;
- timestamp;
- estado da operação, quando aplicável.

A implementação deve sobreviver à reinicialização do contêiner quando um volume persistente estiver configurado.

---

## Novo módulo `store/`

Crie na raiz:

```text
store/
├── Dockerfile
├── requirements.txt
└── store_node.py
```

### `store/Dockerfile`

- Use imagem Python leve e versão compatível com o restante do projeto.
- Instale apenas dependências necessárias.
- Execute `store_node.py` como processo principal.
- Não rode como root se o padrão atual do projeto já utiliza usuário não privilegiado.

### `store/requirements.txt`

- Inclua `paho-mqtt` apenas se essa já for a biblioteca de comunicação usada no repositório.
- Fixe versões de dependências de forma consistente com o projeto.

### `store/store_node.py`

O nó deve:

- identificar `NODE_ID` e `ROLE=PRIMARY|BACKUP` por variáveis de ambiente;
- conectar-se ao Mosquitto com reconexão controlada;
- receber leituras e escritas;
- encaminhar W1 ao primário quando o receptor for backup;
- executar W3, W4 e W5;
- persistir o estado local;
- correlacionar ACKs por `request_id`;
- aplicar timeout no primário enquanto espera W4;
- evitar bloqueio do callback MQTT; use a estrutura de concorrência já adotada pelo projeto ou uma fila/worker simples;
- produzir logs estruturados e legíveis.

Adapte os tópicos MQTT ao padrão existente. Caso não haja padrão suficiente, use uma convenção equivalente a:

```text
store/request/<store_id>
store/replication/<backup_id>
store/ack/<primary_id>
store/response/<sync_id>
store/control/<store_id>
```

Não altere tópicos existentes sem necessidade.

---

## Injeção de falhas

Implemente injeção de falhas controlada exclusivamente por variáveis de ambiente, desativada por padrão.

Use uma configuração clara, por exemplo:

```text
FAIL_MODE=none|crash|omit_receive|omit_send
FAIL_STAGE=idle|on_request|after_primary_write|before_w3|before_w4|before_w5
FAIL_AFTER_COUNT=0
FAIL_REQUEST_ID=
FAIL_ONCE=true
```

Os nomes podem ser ajustados ao padrão do projeto, mas devem permitir reproduzir, no mínimo:

- queda sem pedido em andamento;
- queda ou omissão ao receber W1/R1;
- falha do primário após atualizar localmente e antes de concluir W3-W5;
- falha de backup ao receber W3;
- omissão de W4;
- omissão de W5.

### Semântica esperada

- **Primário indisponível:** escritas falham por timeout; não ocorre eleição; leituras em backups ainda podem responder com suas cópias locais.
- **Backup indisponível:** o primário não declara sucesso sem o ACK desse backup. A operação termina com timeout/erro, sem congelar o sistema.
- **Omissão de resposta:** o solicitante encerra a espera ao atingir o timeout.
- **Retry:** reutilize o mesmo `request_id` ou mantenha uma relação explícita com a tentativa original para impedir duplicidade.

Uma atualização parcialmente replicada deve ser registrada como tal. Não declare consistência que não foi comprovada.

---

## Alterações em `docker-compose.yml`

Adicione os serviços:

```text
store-1  ROLE=PRIMARY
store-2  ROLE=BACKUP
store-3  ROLE=BACKUP
```

Todos devem:

- usar a mesma rede do Mosquitto;
- ter `NODE_ID` exclusivo;
- receber endereço/porta do broker por ambiente;
- ter volume individual para dados e logs;
- ter política de reinício compatível com os testes de crash;
- usar `depends_on` e healthcheck apenas se isso seguir o padrão atual e não mascarar os cenários de falha.

Não configure restart automático de modo que uma simulação de crash seja imediatamente anulada durante o experimento. Se necessário, deixe o comportamento parametrizável por perfil ou variável.

---

## Alterações em `sync/sync_node.py`

Substitua apenas a espera simulada da seção crítica pelo acesso real ao Cluster Store.

Ao obter a seção crítica, o Sync deve:

1. criar uma requisição com `request_id` único;
2. executar uma escrita W1 no Store;
3. aguardar W5 por um timeout configurável, por exemplo `STORE_REQUEST_TIMEOUT_SECONDS`;
4. opcionalmente repetir a tentativa até `STORE_MAX_RETRIES`, usando idempotência;
5. registrar sucesso, timeout ou erro;
6. liberar a seção crítica e continuar o protocolo do Cluster Sync mesmo quando o Store falhar.

O tratamento da falha não pode:

- prender o token/anel ou mecanismo de exclusão mútua;
- deixar locks locais sem liberação;
- encerrar silenciosamente o processo Sync;
- considerar a escrita bem-sucedida sem W5 válido.

Use `try/finally` ou mecanismo equivalente para garantir a saída da seção crítica.

Também forneça uma operação de leitura R1/R2 em ponto coerente com o fluxo atual, para demonstrar que qualquer Store pode atender leituras locais.

---

## Temporizadores e detecção de falha

Implemente obrigatoriamente:

- timeout do Sync aguardando R2/W5;
- timeout do primário aguardando cada W4;
- limpeza de operações pendentes expiradas;
- logs com tempo de início, término e duração.

PING/heartbeat periódico é opcional. Caso seja implementado, use-o apenas para observabilidade/detecção e não para criar eleição de primário.

---

## Logs e observabilidade

Prefira logs JSONL ou outro formato estruturado. Cada evento deve incluir:

```text
timestamp
node_id
role
request_id
event            # W1, W2, W3, W4, W5, R1, R2, timeout, crash, omission
key
value
version
status
source
target
error
```

Não registre apenas mensagens genéricas. Os logs precisam permitir reconstruir o caminho completo de cada operação.

---

## Atualização de `scripts/validate_log.py`

Mantenha as validações existentes do TP02 e acrescente validações do TP03.

O script deve verificar:

1. operações com W5 de sucesso possuem W1 e, quando necessário, W2;
2. todo W5 de sucesso possui W4 dos dois backups;
3. versões não retrocedem em nenhum nó;
4. uma mesma `request_id` não é aplicada duas vezes;
5. ao final de uma execução sem falhas pendentes, primário e backups possuem o mesmo valor e versão;
6. em uma execução com falha, divergências e operações parciais são reportadas explicitamente, sem serem confundidas com sucesso;
7. o Cluster Sync continuou progredindo após timeout do Store;
8. não houve espera infinita/deadlock.

O script deve retornar código de saída diferente de zero quando uma propriedade obrigatória for violada e imprimir uma explicação objetiva da falha.

---

## Testes obrigatórios

Atualize ou crie testes unitários e de integração para cobrir, no mínimo:

### Caminho normal

- escrita enviada diretamente ao primário;
- escrita enviada a um backup e encaminhada por W2;
- replicação nos dois backups;
- W5 somente após dois W4;
- leitura local R1/R2 em cada um dos três nós;
- versões iguais depois de uma escrita concluída.

### Idempotência

- retransmissão da mesma `request_id` não incrementa a versão nem aplica o valor duas vezes.

### Falha de backup

- crash de um backup durante W3/W4;
- omissão de recebimento de W3;
- omissão de envio de W4;
- primário termina por timeout e não envia sucesso falso;
- Cluster Sync libera a seção crítica e continua funcionando.

### Falha do primário

- primário indisponível antes de um pedido;
- primário falha enquanto processa W1/W2;
- primário falha depois da atualização local e antes de W5;
- solicitante termina por timeout e o restante do sistema não congela.

### Falha sem pedido

- Store cai quando não há operação em andamento;
- a próxima operação detecta a indisponibilidade pelo timeout ou mecanismo de controle configurado.

Use timeouts curtos e configuráveis nos testes. Não dependa de `sleep` longo ou temporização frágil.

---

## Documentação e execução

Atualize o `README.md` com:

- arquitetura dos 5 clientes, 5 Syncs, Mosquitto e 3 Stores;
- explicação de W1-W5 e R1-R2;
- decisão de não realizar eleição de primário;
- variáveis de ambiente;
- comandos de build e execução;
- como executar validação e testes;
- como reproduzir cada um dos três cenários da Opção 2;
- limitações conhecidas.

O projeto deve subir com:

```bash
docker compose up --build
```

Inclua comandos reproduzíveis para:

```bash
# execução normal
# falha de backup
# falha do primário
# omissão de W4
# validação final de consistência
```

---

## Processo de trabalho obrigatório

1. Analise primeiro toda a estrutura atual do repositório.
2. Leia `docker-compose.yml`, `sync/sync_node.py`, `client/client.py`, scripts e testes antes de alterar qualquer arquivo.
3. Identifique e preserve convenções de nomes, tópicos MQTT, logging, configuração e testes.
4. Apresente um plano curto de alteração por arquivo.
5. Implemente em etapas pequenas.
6. Execute testes e validações após cada etapa relevante.
7. Não remova funcionalidades corretas do TP02.
8. Não altere requisitos para fazer os testes passarem.
9. Não invente eleição, quórum ou confirmação parcial como sucesso.
10. Ao final, execute o projeto completo e forneça evidências dos resultados.

---

## Critérios de aceite

A implementação só está concluída quando:

- os 3 nós do Cluster Store sobem e se comunicam pelo Mosquitto;
- um Sync pode acessar qualquer Store;
- backups encaminham escrita ao primário por W2;
- a escrita normal percorre W1-W5;
- leituras percorrem R1-R2 localmente;
- dados concluídos ficam iguais nos 3 nós;
- queda e omissão não causam espera infinita;
- W5 de sucesso nunca ocorre sem os dois W4;
- o protocolo de exclusão mútua do TP02 continua progredindo após falha do Store;
- os três cenários da Opção 2 são reproduzíveis;
- `docker compose up --build` funciona;
- testes e `scripts/validate_log.py` passam no cenário normal e detectam corretamente os cenários de falha.

---

## Formato da resposta final do agente

Ao terminar, apresente:

1. resumo da arquitetura implementada;
2. lista de arquivos criados e modificados;
3. explicação objetiva do fluxo W1-W5 e R1-R2;
4. comportamento em cada cenário de falha;
5. comandos exatos para executar e testar;
6. resultados dos testes;
7. limitações ou decisões que dependem de confirmação do professor.
