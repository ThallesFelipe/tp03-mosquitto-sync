```mermaid
sequenceDiagram
    participant C as Cliente
    participant S as Sync local
    participant M as Mosquitto
    participant N as Todos os Sync
    participant R as resource.log

    C->>S: POST /request
    S->>M: ACQUIRE
    M-->>N: ACQUIRE
    N->>N: Adiciona na fila
    S->>S: Espera ser o primeiro
    S->>R: ENTER
    S->>R: EXIT
    S->>M: RELEASE
    M-->>N: RELEASE
    N->>N: Remove da fila
    S-->>C: 200 COMMITTED
```
