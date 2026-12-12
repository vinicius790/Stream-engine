# Especificação Arquitetural de Hiper-Escala — Stream Engine v3.0

## 1. Visão Executiva e Topologia Arquitetural Global

O **Stream Engine v3.0** é uma plataforma distribuída de processamento de fluxos contínuos de eventos (*stream processing*), orientada a baixa latência, alto débito (*throughput*) e garantias determinísticas de consistência sob a semântica *Exactly-Once* de ponta a ponta (*E2E*).

Projetado sob princípios de isolamento de estado, controle de fluxo por crédito e tolerância a falhas assíncrona, o motor unifica a ingestão orientada a *event-time*, operadores de janelamento temporal, detecção de padrões complexos (*CEP* via autômatos finitos), transformações relacionais sobre tabelas dinâmicas (*Dynamic Changelog Tables*) e persistência em camadas com *LSM-Tree* e armazenamento distribuído de objetos.

### Topologia Arquitetural do Motor v3.0

```mermaid
flowchart TD
    subgraph Ingestion["Camada de Ingestão e Protocolo"]
        Kafka["Kafka / Pulsar Source"] -->|Wire Protocol SEWF| IngestGate["Input Gate & Credit Flow"]
        CDC["CDC Debezium Source"] -->|Wire Protocol SEWF| IngestGate
        Socket["Raw TCP / WebSocket"] -->|Wire Protocol SEWF| IngestGate
        IngestGate --> WMGen["Watermark Generator & Aligner"]
    end

    subgraph Runtime["Distributed Runtime & Coordination"]
        WMGen --> KGRouter["Key-Group Partition Router (Murmur3)"]
        Coord["Job Coordinator & Snapshot Master"] -.->|Trigger Checkpoint| BarrierInj["Chandy-Lamport Barrier Injector"]
        BarrierInj --> KGRouter
        KGRouter --> TaskSlotA["Task Slot 0 (Key-Groups 0..255)"]
        KGRouter --> TaskSlotB["Task Slot 1 (Key-Groups 256..511)"]
        KGRouter --> TaskSlotC["Task Slot N (Key-Groups 512..1023)"]
    end

    subgraph Operators["Pipeline de Operadores Stateful"]
        TaskSlotA --> BarrierAlign["Barrier Aligner (Aligned / Unaligned Fallback)"]
        BarrierAlign --> CEP["CEP NFA Pattern Engine"]
        CEP --> TempJoin["Temporal Join & Top-N Heap"]
        TempJoin --> DynTable["Dynamic Table (Changelog Accumulator)"]
    end

    subgraph StorageEngine["Storage & Incremental State Backend"]
        DynTable <--> LSM["LSM Engine (MemTable Concorrente + WAL SEWL)"]
        LSM <--> BloomLRU["Bloom Filter Kirsch-Mitzenmacher & Block Cache"]
        LSM --> SSTCompactor["Compactor (Size-Tiered / Leveled L0..LN)"]
        SSTCompactor --> CkptMgr["Incremental Checkpoint Manager"]
        CkptMgr --> S3FS["Shared Storage / Object Store (Ref Counting)"]
    end

    subgraph Egress["Camada de Egress e Sinks Confiáveis"]
        DynTable --> Outbox["Transactional Outbox (Two-Phase Commit 2PC)"]
        Outbox --> KafkaSink["Kafka Exactly-Once Sink"]
        Outbox --> OLAP["ClickHouse / Iceberg Sink"]
        Outbox --> AlertSink["Dead Letter Queue & Alert Engine"]
    end

    subgraph Observability["Telemetria e Diagnóstico"]
        Runtime -.-> Metrics["OpenMetrics Registry & Prometheus Exporter"]
        StorageEngine -.-> Metrics
        Operators -.-> Flamegraph["Pprof Continuous Profiling & Flamegraphs"]
        Runtime -.-> Lineage["Runtime Data Lineage Tracker"]
    end
```

---

## 2. Deep-Dive no Distributed Runtime de Alta Performance

### 2.1 Alinhamento de Barreiras Chandy-Lamport e Fallback Não-Alinhado (`barrier_aligner`)
O motor adota o algoritmo de Chandy-Lamport com streaming assíncrono de barreiras. Em condições ideais de vazão balanceada, o `barrier_aligner` bloqueia o consumo dos canais que receberam a barreira precocemente, aguardando que todos os canais de entrada do canal upstream alinhem a mesma época de barreira ($Epoch_k$). 

Para mitigar episódios graves de *backpressure* e lentidão sistêmica causada por canais atrasados (*stragglers*), o alinhador monitora o temporizador de alinhamento (`aligned_checkpoint_timeout_ms`). Se o tempo limite expirar antes que o canal retardatário entregue sua barreira, o motor transiciona deterministicamente para o modo **Unaligned Checkpoint**. Nesse modo, os dados já presentes nos *in-flight input buffers* e *output buffers* são serializados diretamente no snapshot do checkpoint, permitindo que a barreira ultrapasse os dados retidos nos canais e o checkpoint seja concluído sem bloquear o fluxo.

```mermaid
sequenceDiagram
    autonumber
    participant Ch0 as Canal Upstream 0 (Rápido)
    participant Ch1 as Canal Upstream 1 (Lento/Straggler)
    participant Gate as Input Gate & Barrier Aligner
    participant State as Local State Backend (LSM)
    participant Storage as Shared Storage (Object Store)

    Ch0->>Gate: Record(K1), Record(K2)
    Ch1->>Gate: Record(K3)
    Ch0->>Gate: Barrier(Epoch 42)
    Note over Gate: Alinhamento Alinhado Iniciado.<br/>Ch0 entra em buffer pause.
    Ch0->>Gate: Record(K4) [Bufferizado em Input Gate]
    
    alt Cenário A: Alinhamento Concluído dentro do SLA
        Ch1->>Gate: Record(K5)
        Ch1->>Gate: Barrier(Epoch 42)
        Note over Gate: Barreiras Alinhadas em todos os canais upstream.
        Gate->>State: Dispara Snapshot Local da MemTable (Epoch 42)
        State->>Storage: Grava SSTables e Manifest (Ref Counted)
        Gate->>Ch0: Desbloqueia Ch0 e emite Record(K4)
        Gate->>Ch1: Emite Barrier(Epoch 42) downstream
    else Cenário B: Timeout Expirado -> Transição para Unaligned Fallback
        Note over Gate: aligned_checkpoint_timeout_ms atingido!
        Note over Gate: Transição para Checkpoint Não-Alinhado.
        Gate->>Storage: Persiste In-Flight Buffers de Ch0 (Record K4) e buffers de Ch1
        Gate->>State: Dispara Snapshot Assíncrono Local (Epoch 42)
        Gate->>Ch0: Retoma processamento imediato sem esperar barreira de Ch1
        Gate->>Ch1: Envia Barrier(Epoch 42) imediatamente para jusante
    end
```

### 2.2 Roteamento por Key-Groups e Re-escalonamento Resiliente (`key_group`)
O particionamento de estado utiliza grupos estáticos de chaves (*Key-Groups*), configurados por padrão em $M = 1024$ ou $M = 4096$:

$$\text{KeyGroupId} = \text{MurmurHash3\_x86\_32}(\text{key}, \text{seed}) \pmod M$$

A atribuição aos operadores downstream com paralelismo $P$ é contígua:

$$\text{Range}(Subtask_i) = \left[ \left\lfloor \frac{i \cdot M}{P} \right\rfloor, \left\lfloor \frac{(i+1) \cdot M}{P} \right\rfloor - 1 \right]$$

Essa divisão permite que operações de escalonamento elástico (aumento ou redução de nós) realizem apenas a transferência atômica de arquivos SSTable correspondentes aos intervalos de *Key-Groups*, dispensando redistribuição ou recomputação completa do estado chaveado.

### 2.3 Controle de Fluxo Baseado em Créditos (`credit_flow`)
O protocolo de comunicação inter-nós baseia-se em um modelo *Credit-Based Flow Control* em nível de canal de transporte:
1. Cada subtask downstream aloca um pool fixo de buffers livres compartilhados (*Floating Buffers*) e créditos dedicados (*Exclusive Buffers*) por canal de entrada.
2. O receptor envia mensagens de anúncio de créditos (`CreditGrant(channel_id, num_credits)`) ao transmissor upstream.
3. O transmissor só pode despachar pacotes de dados se $\text{AvailableCredits} > 0$, consumindo um crédito por frame de rede.
4. Quando o receptor sofre degradação de processamento local, ele suspende a renovação de créditos, provocando a retenção controlada na origem sem saturar os buffers de socket TCP e sem invocar degradação do sistema operacional (*TCP zero-window deadlocks*).

### 2.4 Escalonador Cooperativo e Topologia de Execução (`scheduler`)
O `scheduler` opera com um modelo cooperativo e assíncrono baseado em *Event Loops* por CPU core (Worker Threads vinculadas via afinidade de processador). Cada `TaskSlot` executa cadeias de operadores (*Operator Chains*) compactadas em uma única pilha de execução na memória, eliminando context-switching entre operadores adjacentes sem embaralhamento (*pipelined forwarding*).

### 2.5 Alinhamento de Watermarks Distribuídos (`watermark_aligner`)
Para fluxos multi-partição, o alinhador de marcas d'água garante a monotonicidade estrita do tempo de evento:

$$WM_{\text{node}} = \min_{c \in \text{Canais Ativos}} (WM_c)$$

Para evitar bloqueios causados por partições ociosas que deixam de emitir registros temporariamente, o `watermark_aligner` implementa um mecanismo de *Idle Partition Detection*: após `idle_timeout_ms` sem eventos em um canal, ele é marcado como inativo e temporariamente excluído do cálculo do $\min$, sendo reintegrado imediatamente após o recebimento do próximo registro.

---

## 3. Deep-Dive em Armazenamento Concorrente e Estado Incremental

### 3.1 Write-Ahead Logging com CRC32C e Flush Atômico (`durable` WAL v1 `SEWL`)
Todas as mutações de estado chaveado são persistidas inicialmente no Write-Ahead Log proprietário versão 1, denominado `SEWL` (*Stream Engine Write Log*). O frame físico possui layout rígido:

```
+---------------+----------------+-------------------+--------------------+--------------------+
| Magic Bytes   | Sequence Num   | Payload Length    | CRC32C Checksum    | Binary Payload     |
| (4 bytes)     | (8 bytes, LE)  | (4 bytes, uint32) | (4 bytes, Castagn) | (Length bytes)     |
| 0x53 0x45 0x57|                |                   |                    |                    |
| 0x4C ("SEWL") |                |                   |                    |                    |
+---------------+----------------+-------------------+--------------------+--------------------+
```

- **Group Commit Assíncrono:** Múltiplas mutações em concorrência são unificadas em buffers de memória circular de 64 KB antes da chamada `fdatasync`/`FlushFileBuffers`.
- **Validação de Integridade:** No momento da recuperação (*recovery replay*), qualquer divergência de CRC32C na cauda do arquivo aciona o corte seguro no último registro consistente (*zero-hole recovery*).

### 3.2 LSM-Tree Storage Engine (`lsm`)
O motor de estado local organiza-se como uma estrutura *Log-Structured Merge-Tree*:
1. **MemTable Ativa:** Implementada sobre uma `SkipList` concorrente *lock-free*, suportando inserções e leituras atômicas com complexidade temporal $O(\log N)$.
2. **MemTable Imutável:** Quando a MemTable atinge o limiar `write_buffer_size` (padrão 64 MB), ela torna-se somente-leitura e uma nova MemTable ativa é instanciada.
3. **SSTable (Sorted String Table):** A MemTable imutável sofre *flush* assíncrono para disco como uma SSTable imutável contendo blocos de dados comprimidos via Zstandard (Zstd), índice de blocos esparsos e rodapé (*Footer*) com magic number e ponteiros para metadados.
4. **Política de Compactação:** Utiliza compactação nivelada (*Leveled Compaction*). O nível L0 contém SSTables com faixas de chaves sobrepostas. A partir de L1 até LN, cada nível é estritamente particionado e ordenado sem sobreposição de chaves, mantendo fator de amplificação geométrica de 10x por nível.

### 3.3 Filtros de Bloom Otimizados e Cache Multinível (`bloom_cache`)
Para evitar operações de E/S de disco para chaves inexistentes, cada SSTable armazena um filtro de Bloom otimizado via algoritmo de **Kirsch-Mitzenmacher**:

$$g_i(x) = h_1(x) + i \cdot h_2(x) \pmod m, \quad i \in [0, k-1]$$

Onde $h_1$ e $h_2$ são derivados a partir de uma única avaliação do hash de 64 bits `MurmurHash3`, reduzindo o custo computacional de calcular $k$ funções de dispersão independentes e garantindo uma taxa de falso positivo $\le 1\%$ com apenas 10 bits por chave.
O sistema possui ainda um cache LRU em memória com eviction de segunda chance para blocos de dados descomprimidos de SSTables frequentemente acessados (*hot keys*).

### 3.4 Checkpoints Incrementais Baseados em Reference Counting (`incremental_ckpt`)
Ao término da gravação de novas SSTables na compactação ou flush, os arquivos são carregados de forma assíncrona para o armazenamento compartilhado distribuído (ex.: bucket S3 ou subsistema compartilhado). O checkpoint salva unicamente o arquivo de manifesto contendo a lista dos nomes e hashes de arquivos SSTable ativos.
- **Reference Counting:** Cada SSTable em disco remoto possui uma contagem atômica de referências associadas aos snapshots/checkpoints retidos.
- **Garbage Collection Concorrente:** Quando o coordenador expira um checkpoint anterior conforme a política de retenção, o contador das SSTables associadas é decrementado. O arquivo só é excluído fisicamente quando a contagem de referências atinge zero.

---

## 4. Deep-Dive em Operadores de Event-Time, CEP, Dynamic Tables e SQL Optimizer

### 4.1 Semântica de Janelas Temporais e Late Data Handling
O motor suporta três categorias primárias de janelamento baseadas em `event-time`:
- **Tumbling Windows:** Intervalos fixos e disjuntos $[T_{\text{start}}, T_{\text{end}})$.
- **Sliding Windows:** Intervalos móveis definidos por tamanho de janela e deslocamento (*slide*).
- **Session Windows:** Intervalos dinâmicos definidos por ausência de atividade (*gap timeout*), suportando mesclagem dinâmica de sessões (*session merging*) quando registros intercalados chegam tardiamente.
- **Allowed Lateness:** Eventos recebidos após o avanço do watermark para além de $T_{\text{end}}$, mas dentro da janela de tolerância permitida, acionam reavaliação incremental com emissão de registros de retração (*retractions*). Eventos fora da tolerância são direcionados para um canal lateral (*Side Output*).

### 4.2 Complex Event Processing (CEP) e Autômatos Finitos Não-Determinísticos (NFA)
O subsistema de detecção de eventos complexos compila especificações de padrões em autômatos finitos não determinísticos (NFA):
- **Estados:** `Start`, `PatternState`, `FinalAccept`.
- **Transições:**
  - `Take`: Consome o evento e avança para o próximo estado.
  - `Proceed`: Avança para o próximo estado sem consumir o evento (transição $\epsilon$).
  - `Ignore`: Ignora o evento e permanece no estado atual.
- **Modos de Contiguidade:**
  - *Strict Contiguity*: Próximo evento deve corresponder imediatamente ao predicado.
  - *Relaxed Contiguity*: Eventos intermediários não correspondentes são ignorados até a chegada do próximo predicado válido.
  - *Non-Deterministic Relaxed Contiguity*: Permite múltiplas bifurcações de branches ativas para matching concorrente.
O ciclo de vida das instâncias do autômato é armazenado na LSM-Tree, com limpeza automática por janela temporal de expiração.

### 4.3 Tabelas Dinâmicas e Processamento de Changelog Stream
O motor unifica streams e tabelas por meio da abstração de *Dynamic Tables*. Um stream contínuo é interpretado como um log de mutações estruturado:
- `+I` (`Insert`): Novo registro introduzido na relação.
- `-U` (`Update_Before`): Retração do estado prévio da chave em agregações.
- `+U` (`Update_After`): Nova versão materializada da chave.
- `-D` (`Delete`): Remoção completa da chave da relação.

Os operadores de agregação downstream mantêm acumuladores no estado chaveado e emitem pares de retração `-U`/`+U` para sinks analíticos, assegurando integridade relacional contínua.

### 4.4 Esboços Probabilísticos (Probabilistic Sketches)
Para agregações em escala extrema sem crescimento volumétrico desordenado de memória:
- **HyperLogLog (HLL):** Estimação de contagem distinta (*Cardinality Estimation*) com erro padrão $\approx 1.04 / \sqrt{m}$, usando registradores de 6 bits e correção de viés para cardinalidades ultra-baixas e ultra-altas.
- **Count-Min Sketch:** Matriz de profundidade $d$ e largura $w$ para estimativa de frequência pontual e quantis com garantia de erro aditivo $\epsilon$ e probabilidade de falha $\delta$:

$$w = \left\lceil \frac{e}{\epsilon} \right\rceil, \quad d = \left\lceil \ln \frac{1}{\delta} \right\rceil$$

### 4.5 Junções Temporais (Temporal Joins) e Operadores Top-N
- **Temporal Table Join:** Junção de um stream transacional veloz com uma tabela de dimensão que evolui no tempo, correlacionando o registro do fluxo com a versão exata da dimensão válida no $T_{\text{event}}$ do evento primário (*as-of point-in-time join*).
- **Top-N Streaming Operator:** Determinação contínua das $K$ maiores entidades por janela ou partição. Mantém em memória uma árvore rubro-negra ou *b-heap* indexada combinada com estado na LSM-Tree, emitindo retrações ordenadas quando uma chave supera o limiar mínimo de corte.

### 4.6 Streaming SQL Optimizer
O compilador de consultas converte sentenças SQL em DAGs físicas executáveis:
1. **Parser & Validador Semântico:** Geração de árvore sintática abstrata (AST) tipada.
2. **Logical Plan Representation:** Representação intermediária em álgebra relacional estendida para streams (operadores `StreamScan`, `StreamFilter`, `WindowAggregate`, `TemporalJoin`).
3. **Heurísticas de Otimização Lógica:**
   - *Pushdown* de predicados e projeções antes das operações de embaralhamento (*shuffles*).
   - Eliminação de retrações desnecessárias (*retraction pruning*) quando a chave primária downstream dispensa o evento `-U`.
   - Fusão de janelas com carimbos idênticos.
4. **Physical Plan Generation:** Mapeamento dos operadores relacionais em `TaskSlots` com geração de código especializado (*codegen* de avaliadores de expressão).

---

## 5. Resiliência Industrial, Chaos Engineering, Protocolo Wire e Telemetria

### 5.1 Protocolo Binário Wire SEWF (Stream Engine Wire Frame)
Toda a comunicação inter-processos e inter-nós é encapsulada no protocolo binário customizado de baixa sobrecarga `SEWF`:

```
Byte Offset:
00 - 03: [Magic Bytes: 0x53 0x45 0x57 0x46] ("SEWF")
04 - 05: [Protocol Version: uint16] (v3 = 0x0003)
06 - 06: [Frame Type: uint8]
         (0x01: Data Batch, 0x02: Barrier, 0x03: Watermark,
          0x04: Credit Grant, 0x05: Heartbeat Ping, 0x06: Heartbeat Pong)
07 - 07: [Flags: uint8] (Bit 0: Compressed Zstd, Bit 1: Is Retraction, Bit 2: EndOfStream)
08 - 15: [Stream ID / Task ID: uint64 LE]
16 - 23: [Sequence Number: uint64 LE]
24 - 27: [Payload Length: uint32 LE]
28 - 31: [CRC32C Checksum do Payload: uint32 LE]
32 - ..: [Payload Serializado]
```

O analisador (*zero-copy byte parser*) valida os cabeçalhos sem cópias intermediárias na memória e delega a descompressão Zstandard apenas quando o bit de compressão nas *flags* está ativo.

### 5.2 Evolução de Schemas e Compatibilidade de Estado
O estado persistido nos checkpoints é serializado utilizando metadados de esquema com IDs estáveis por campo:
- **Compatibilidade Retroativa e Futura:** Novos campos opcionais podem ser adicionados sem quebrar snapshots antigos (*Forward/Backward Schema Evolution*).
- **Tipos de Serializadores Nativos:** Cada tipo possui um descritor de versão (`TypeSerializerSnapshot`). Quando um job é submetido com um esquema de dados alterado, o motor compara a assinatura do snapshot anterior com o novo descritor, invocando uma rotina de migração *on-the-fly* das SSTables se a migração for permitida, ou abortando a inicialização de forma segura caso ocorra incompatibilidade destrutiva.

### 5.3 Padrão Transactional Outbox e Sinks com Exactly-Once E2E
A consistência ponta a ponta apoia-se no protocolo de duas fases (*Two-Phase Commit - 2PC*):
1. **Pre-Commit na Barreira:** Quando o operador de Sink intercepta a barreira de checkpoint $Epoch_k$, ele encerra a transação atual no sistema de destino (`preCommit`) e marca o estado pendente no checkpoint.
2. **Gravação do Estado:** O coordenador valida que todos os operadores e sinks confirmaram com sucesso o snapshot daquela época.
3. **Commit Definitivo:** O coordenador despacha um broadcast de notificação `CheckpointComplete(Epoch_k)`. Os sinks então executam o `commit` atômico na fonte externa (ex.: marcando transações como lidas no Kafka ou consolidando arquivos de dados no Apache Iceberg).
4. **Idempotência e Recuperação:** Em caso de falha prévia ao `commit`, a inicialização do job reabre as transações pendentes registradas no estado e invoca `abort` ou retenta o `commit` deterministicamente.

### 5.4 Chaos Engineering & Resiliência a Falhas Injetadas
O motor é submetido a baterias de testes caóticos contínuos (*Chaos Injection Suite*):
- **Partição de Rede (Split-Brain / Network Partitioning):** O cluster utiliza quórum com lease renovado periodicamente. Subtasks isoladas da liderança por mais de 3 períodos de heartbeat auto-encerram suas operações para prevenir escrita divergente.
- **Morte Súbita de Processos (SIGKILL):** Ao encerrar um nó abruptamente, as réplicas ou os novos workers iniciam a partir do último checkpoint consolidado no armazenamento compartilhado, executando replay a partir dos offsets registrados no log do broker upstream até o tempo atual.
- **Corrupção de Disco e Injeção de Latência:** O sistema isola discos defeituosos e degrada graciosamente as operações de I/O por meio de retentativas exponenciais com jitter aleatório.

### 5.5 Observabilidade, OpenMetrics, Flamegraphs e Rastreabilidade de Linhagem
O Stream Engine v3.0 implementa instrumentação nativa sem impacto crítico no débito operacional:

- **OpenMetrics Exporter:** Servidor HTTP `/metrics` expondo métricas essenciais para raspagem pelo Prometheus:
  - `stream_engine_processed_records_total{job="etl", task="topn"}`: Contador cumulativo de eventos consumidos.
  - `stream_engine_watermark_lag_seconds{job="etl", task="window"}`: Atraso do tempo de evento em relação ao relógio de parede (*wall-clock*).
  - `stream_engine_barrier_alignment_duration_seconds{job="etl"}`: Histograma com percentis p50, p95, p99 da latência de alinhamento de barreiras.
  - `stream_engine_lsm_memtable_size_bytes{node="worker-01"}`: Volume em bytes alocado na SkipList de memória.
- **Profiling Contínuo e Flamegraphs:** Endpoints compatíveis com `pprof` nativo (`/debug/pprof/profile` e `/debug/pprof/heap`) permitindo a extração instantânea de Flamegraphs de CPU e alocação de memória para detecção precisa de pontos quentes (*hotspots*).
- **Runtime Data Lineage:** Cada registro no pipeline é rastreado por um identificador de linhagem determinístico (*Lineage Context*), gravando as origens dos fluxos, operadores aplicados e destinos finais em metadados compatíveis com a especificação **OpenLineage**, facilitando governança de dados corporativa e análise forense de incidentes de produção.
