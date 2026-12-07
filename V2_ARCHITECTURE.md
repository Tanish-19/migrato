# Migrato V2 architecture

```mermaid
flowchart LR
    A[MySQL integrated writers] --> S[MySQL]
    S --> D[Debezium]
    D --> K[Ordered Kafka stream]
    K --> R[Transaction replay]
    R --> P[PostgreSQL data and checkpoint]
    R --> J[Changed primary keys per transaction]
    S --> V[Matching read views at first marker]
    P --> V
    V --> G[Durable online verification generation]
    G --> C[Final marker and incremental comparison]
    J --> C
    C --> X[Atomic application route]
    C --> Y[Independent full comparison after release]
```

The existing snapshot, stream, durable transaction ledger and worker lease remain the foundation. Online verification temporarily stops replay to take ownership of marker draining. It establishes the two read views while all source writers honor the same fence, then releases the fence and restarts a previously running worker. A single complete online generation identifies the baseline for the next cutover.

Final cutover takes the same lease and writer fence, drains a second marker and validates journal continuity against the final applied watermark. It compares changed primary keys in batches and synchronizes sequences before committing the new route. Before switching, it pins two independent audit read views to the verified final data. The full audit runs after the writer fence is released. See [the correctness protocol](V2_CORRECTNESS_PROTOCOL.md).
