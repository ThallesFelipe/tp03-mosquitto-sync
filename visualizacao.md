# Diagramas do TP03

## Arquitetura

```mermaid
flowchart LR
    C[5 clientes] -->|HTTP| S[5 nós Cluster Sync]
    S <-->|ACQUIRE / RELEASE<br/>MQTT QoS 2| M[Mosquitto]
    S -->|W1 ou R1<br/>MQTT QoS 1| P[store-1<br/>PRIMARY fixo]
    S -->|W1 ou R1| B2[store-2<br/>BACKUP]
    S -->|W1 ou R1| B3[store-3<br/>BACKUP]
    B2 -->|W2| P
    B3 -->|W2| P
    P -->|W3| B2
    P -->|W3| B3
    B2 -->|W4| P
    B3 -->|W4| P
    P -->|W5| S
```

## Escrita enviada inicialmente a um backup

```mermaid
sequenceDiagram
    participant C as Cliente
    participant S as Sync
    participant B2 as store-2 (backup)
    participant P as store-1 (primário)
    participant B3 as store-3 (backup)

    C->>S: POST /request
    S->>S: obtém seção crítica
    S->>B2: W1(request_id, value)
    B2->>P: W2(mesmo request_id)
    P->>P: aplica e persiste versão N
    par replicação
        P->>B2: W3(value, versão N)
        B2->>B2: aplica idempotente
        B2->>P: W4
    and
        P->>B3: W3(value, versão N)
        B3->>B3: aplica idempotente
        B3->>P: W4
    end
    P->>S: W5 success somente após os dois W4
    S->>B2: R1
    B2->>S: R2(value, versão N)
    S->>S: EXIT e RELEASE
    S-->>C: 200 COMMITTED
```

## Falha de backup

```mermaid
sequenceDiagram
    participant S as Sync
    participant P as store-1
    participant B2 as store-2
    participant B3 as store-3

    S->>P: W1
    P->>B2: W3
    B2--xP: W4 omitido ou crash
    P->>B3: W3
    B3->>P: W4
    Note over P: timeout; ACKs=[store-3]
    P->>S: W5 timeout (nunca success)
    S->>S: EXIT + RELEASE
```
