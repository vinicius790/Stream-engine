# Especificação Arquitetural Industrial — Stream Engine V4.0
**Documento Técnico Normativo — Plataforma Distribuída de Processamento de Fluxos e Analytics Online**  
*Classificação: Engenharia de Sistemas Críticos / Arquitetura Corporativa de Baixa Latência*  
*Versão: 4.0.0-PROD | Status: Aprovado para Engenharia*

---

## 1. Visão Geral e Filosofia de Engenharia

O **Stream Engine V4.0** é uma infraestrutura distribuída de computação em fluxo contínuo projetada para operar sob garantias determinísticas de processamento *exactly-once*, latência sub-milisegundo e throughput na escala de dezenas de milhões de eventos por segundo por nó físico. 

A arquitetura converge conceitos de sistemas distribuídos de alta resiliência, computação colunar analítica com alocação fora do heap (off-heap) e aprendizado de máquina contínuo (*online continual learning*), eliminando barreiras entre processamento transacional (OLTP/CDC) e analítico (OLAP/Streaming SQL).

### 1.1 Decomposição Completa dos 13 Domínios Canônicos V4.0

O sistema está decomposto em 13 domínios funcionais estritamente isolados através de fronteiras de abstração limpas e contratos de interface invariantes:

1. **`cluster`**: Gerenciamento de topologia de nós, consenso distribuído tolerante a falhas (Raft Multi-Group), descoberta adaptativa de membros (SWIM Lifeguard) e orquestração de topologias ativas com controle de quórum dinâmico.
2. **`columnar`**: Motor de representação e transformação colunar baseado no padrão Apache Arrow v2 IPC, seleção vetorizada, buffers off-heap alocados em Buddy Arena e operadores com aceleração SIMD (AVX-512 / ARM Neon).
3. **`analytics`**: Algoritmos de aprendizado contínuo, estimativa estatística streaming de passagem única ($O(1)$ espaço e tempo), detecção de deriva conceitual (Concept Drift com ADWIN) e perfil de matriz em tempo real (STOMP/FLUSS).
4. **`security`**: Camada Zero-Trust transversal com autenticação mTLS/SPIFFE, autorização ABAC/RBAC, tokenização FPE de PII em trânsito, criptografia envelope (ChaCha20-Poly1305 / AES-256-GCM) e ledger de auditoria Merkle imutável.
5. **`connector`**: Adaptadores bidirecionais de alto rendimento para barramentos de mensageria (Kafka, Pulsar, Kinesis, RabbitMQ) e motores de captura de dados de alteração (Debezium CDC com semântica Before/After).
6. **`sql`**: Parser e compilador ANSI SQL streaming com janelas temporais dinâmicas (`TUMBLE`, `HOP`, `CUMULATE`, `OVER`), junções intervalares e correspondência declarativa de padrões complexos (`MATCH_RECOGNIZE`).
7. **`operator`**: Primitivas físicas de execução (Filter, Project, Window, Aggregate, Grace Hash Join, Top-K, External Sort) instanciadas como pipelines reativos baseados em push colunar.
8. **`telemetry`**: Coleta de métricas estruturadas OpenTelemetry, tracing distribuído de contexto propagado (W3C Trace Context) e observabilidade SRE orientada a queima de erro (*Multi-Window Multi-Burn-Rate*).
9. **`runtime`**: Escalonamento de corrotinas/tarefas cooperativas atadas a afinidade de núcleo de CPU (*thread-per-core* sem disputa de lock), filas circulares SPSC/MPSC e controle de fluxo reativo.
10. **`state`**: Armazenamento durável de estado transacional particionado, apoiado por LSM-Trees com RocksDB customizado/Speedb, suporte a checkpoints não-alinhados Chandy-Lamport e descarregamento para armazenamento de objetos.
11. **`sink`**: Emissão transacional em dois estágios (2PC) para bancos de dados relacionais, barramentos de mensageria e data lakes analíticos (Apache Iceberg v2 com Merge-on-Read e arquivos de deleção posicional).
12. **`resilience`**: Recuperação adaptativa de partições (*Pipelined Region Failover*), isolamento contra falhas em cascata, disjuntores (*circuit breakers*) adaptativos e auto-cura determinística.
13. **`codec`**: Serialização zero-copy de ultra-baixa latência (FlatBuffers, Cap'n Proto e Arrow IPC) com evolução de esquema para frente e para trás e verificação de compatibilidade em tempo de execução.

---

## 2. Topologia do Cluster e Governança Distribuída

### 2.1 Consenso Distribuído Raft de Alta Resiliência

O domínio `cluster` implementa uma variante estendida do protocolo de consenso **Raft**, enriquecida com otimizações industriais essenciais para cargas de streaming com alta taxa de escrita e leitura de metadados:

*   **Fase de Pre-Vote**: Previne desestabilização provocada por nós com partições transitórias de rede. Antes de incrementar formalmente o `term`, o candidato solicita votos provisórios com seu termo atual; somente se a maioria responder positivamente ele avança para o termo $T+1$.
*   **Pipeline de Replicação de Log Assíncrono**: Desacopla o envio de `AppendEntries` da espera por fsync local no líder, mantendo anéis circulares de IPC baseados em memória compartilhada ou sockets TCP configurados com `TCP_NODELAY`.
*   **ReadIndex Linearizável**: Leituras de metadados não exigem gravação de logs. O líder verifica periodicamente se ainda detém o quórum consultando um batimento cardíaco leve e atende a requisição localmente no índice de commit atual, eliminando round-trips dispendiosos.
*   **Transferência Explícita de Liderança**: Permite manutenção programada e rebalanceamento de carga forçando o nó líder a drenar seu backlog e passar o cetro sem provocar eleições competitivas.
*   **Compactação e Snapshot Dinâmico (`InstallSnapshot`)**: Logs antigos são descartados periodicamente substituídos por um estado compacto particionado por streaming direto via gRPC/HTTP2 com controle de fluxo.

```mermaid
stateDiagram-v2
    [*] --> Follower: Inicialização do Nó
    
    state Follower {
        [*] --> Idle
        Idle --> PreCandidate: Timeout de Eleição Expirado
    }

    state PreCandidate {
        [*] --> DispararPreVote
        DispararPreVote --> PreVoteRejeitado: Quórum Negado
        DispararPreVote --> Candidate: Quórum Aprovado
        PreVoteRejeitado --> Idle: Retorna a Follower
    }

    state Candidate {
        [*] --> IncrementarTermo
        IncrementarTermo --> VotarEmSiMesmo
        VotarEmSiMesmo --> BroadcastRequestVote
        BroadcastRequestVote --> Leader: Maioria de Votos Obtida
        BroadcastRequestVote --> SplitBrainTimeout: Timeout de Votação
        SplitBrainTimeout --> DispararPreVote: Nova Tentativa
    }

    state Leader {
        [*] --> EnviarHeartbeats
        EnviarHeartbeats --> LogReplication: Novo Comando Recebido
        LogReplication --> QuorumAcknowledge: Espera Quórum
        QuorumAcknowledge --> ApplyStateMachine: Commit & Aplicação
        ApplyStateMachine --> EnviarHeartbeats
        
        state ReadIndexWorkflow {
            [*] --> SalvarReadIndex
            SalvarReadIndex --> ConfirmarQuorumLider
            ConfirmarQuorumLider --> AguardarApplyIndex
            AguardarApplyIndex --> ServirLeituraLinearizavel
        }
        
        state SnapshotWorkflow {
            [*] --> DetectarLagSeguidor
            DetectarLagSeguidor --> ChunkSnapshotStreaming
            ChunkSnapshotStreaming --> InstallSnapshotAck
        }
    }

    Leader --> Follower: Descobre Termo Superior
    Candidate --> Follower: Descobre Líder Legítimo / Termo Superior
    PreCandidate --> Follower: Descobre Líder Ativo
```

### 2.2 Descoberta de Nós e Detecção de Falhas: SWIM Lifeguard + $\Phi$-Accrual

A adesão de novos nós e a saúde da malha do cluster utilizam o protocolo **SWIM** enriquecido com as extensões **Lifeguard** (para suprimir falsos positivos decorrentes de pausas de Garbage Collection ou contenção temporária de CPU) associado ao detector de falhas probabilístico **$\Phi$-Accrual** de Hayashibara et al.

#### Formulação Matemática do Detector $\Phi$-Accrual
Em vez de um limiar binário de timeout (Up/Down), o detector modela os intervalos entre batimentos cardíacos ($X$) como uma distribuição normal com janela deslizante de tamanho $W$:

$$\mu = \frac{1}{W} \sum_{i=1}^W x_i, \quad \sigma^2 = \frac{1}{W} \sum_{i=1}^W (x_i - \mu)^2$$

A probabilidade de que um intervalo decorrido $t - t_{\text{last}}$ ocorra sem que o nó esteja morto é dada pela integral de cauda da distribuição gaussiana:

$$P_{\text{later}}(t - t_{\text{last}}) = \frac{1}{\sigma \sqrt{2\pi}} \int_{t - t_{\text{last}}}^\infty \exp\left(-\frac{(u - \mu)^2}{2\sigma^2}\right) du$$

O valor de suspeição $\Phi$ é calculado por:

$$\Phi = -\log_{10}\left(P_{\text{later}}(t - t_{\text{last}})\right)$$

Se $\Phi \ge \Phi_{\text{threshold}}$ (tipicamente fixado entre $8.0$ e $12.0$ em redes corporativas), o nó é marcado como `SUSPECT` e submetido a sondagem indireta SWIM Lifeguard; se persistir, é declarado `DEAD` e o failover de suas regiões de execução é iniciado.

```mermaid
flowchart TD
    subgraph Monitoramento_SWIM_Lifeguard["Malha de Nós: SWIM Lifeguard + Detecção de Falha"]
        NodeA["Nó Inspetor (Ping Origin)"]
        NodeB["Nó Alvo (Suspeito)"]
        Proxy1["Nó Auxiliar 1"]
        Proxy2["Nó Auxiliar 2"]
        
        NodeA -->|"1. Ping Direto (Intervalo T)"| NodeB
        NodeA -.->|"Timeout t_ack sem resposta"| SuspCheck{"Phi-Accrual > Threshold?"}
        SuspCheck -->|"Sim (Phi >= 8.0)"| IndirectPing["2. Disparar Ping-Req Indireto"]
        SuspCheck -->|"Não (Variação Aceitável)"| KeepWaiting["Aguardar Próximo Ciclo"]
        
        IndirectPing -->|"Ping-Req"| Proxy1
        IndirectPing -->|"Ping-Req"| Proxy2
        Proxy1 -->|"Ping Secundário"| NodeB
        Proxy2 -->|"Ping Secundário"| NodeB
        
        NodeB -.->|"Falha na resposta indireta"| FailDetect["Estado SUSPECT (Incarnation Counter)"]
        FailDetect -->|"Período de Graça Lifeguard Esgotado"| ClusterEvent["Disseminação de Infecção (DEAD)"]
    end

    subgraph Failover_JobManager["JobManager: Pipelined Region Failover"]
        ClusterEvent --> JM["JobManager Master"]
        JM --> TopoGraph["Grafo de Tarefas / Regiões Pipelined"]
        TopoGraph --> Isolate["Isolar Exclusivamente Região Afetada"]
        Isolate --> CancelTasks["Cancelar Tasks da Região Afetada"]
        CancelTasks --> ResetInputStreams["Rebobinar Consumidores para Último Checkpoint Válido"]
        ResetInputStreams --> AllocateNewWorkers["Re-alocar Slots em Workers Saudáveis"]
        AllocateNewWorkers --> ResumeExecution["Retomar Execução com Garantia Exactly-Once"]
    end
```

---

## 3. Motor de Execução Vetorizada e Memória Colunar

### 3.1 Apache Arrow IPC e Alocação de Memória Off-Heap

O Stream Engine V4.0 processa dados internamente no formato colunar in-memory **Apache Arrow v2**:
*   **Zero-Copy Serialization**: Mensagens lidas de sockets ou barramentos colunares são mapeadas diretamente para `ArrowRecordBatch` sem deserialização intermediária para objetos da JVM/heap.
*   **Alocador Buddy Arena Off-Heap**: O gerenciamento de memória bruta opera sobre blocos contíguos de tamanho uniforme alocados fora do coletor de lixo (usando `Unsafe` ou chamadas `posix_memalign`), evitando completamente pausas de GC.
*   **Vetores de Seleção (Selection Vectors)**: Operações de filtragem e particionamento produzem arrays de inteiros (`int32[]`) que indexam as posições válidas, sem copiar ou reorganizar os dados físicos originais.
*   **Late Materialization (Materialização Tardia)**: Colunas pesadas (strings longas, blobs ou estruturas aninhadas) só são lidas ou montadas no estágio final do pipeline (ex: na escrita do Sink ou agregação final), economizando largura de banda do barramento de memória (L1/L2/L3 cache misses).

### 3.2 Operadores Vetorizados: Grace Hash Join e K-Way External Merge Sort

*   **Grace Hash Join Vetorizado**: Para junções de fluxo que excedem o orçamento de memória rápida off-heap, o operador particiona os registros em $N$ buckets utilizando funções de hash SIMD. Se um bucket excede o limite alocado na Buddy Arena, ele é descarregado temporariamente em arquivos colunares em SSD NVMe com compressão LZ4 de passagem rápida.
*   **Out-of-Core K-Way External Merge Sort**: Para ordenações por Event-Time ou junções ordenadas (Sort-Merge), blocos classificados em memória via Radix Sort SIMD são descarregados e posteriormente intercalados usando uma fila de prioridade (*min-heap* de ponteiros de cursores Arrow).

```mermaid
flowchart LR
    subgraph Ingestao_OffHeap["Ingestão e Alocação Off-Heap"]
        InRaw["Fluxo de Bytes Bruto (Socket/Kafka)"] --> IPC["Arrow IPC Streaming Reader"]
        IPC --> Arena["Buddy Arena Memory Allocator (Off-Heap)"]
        Arena --> Batches["RecordBatches Colunares (Offsets, Validity, Values)"]
    end

    subgraph Execucao_Vetorizada["Execução SIMD Vetorizada"]
        Batches --> Predicate["Operador de Filtro SIMD (AVX-512)"]
        Predicate --> SelVec["Selection Vector (Array de Índices Filtrados)"]
        SelVec --> LateMat["Late Materialization (Projeção Seletiva)"]
        LateMat --> HashPart{"Grace Hash Join (Tamanho > Arena?)"}
        
        HashPart -->|"Cabe na Memória"| InMemJoin["In-Memory SIMD Hash Table Join"]
        HashPart -->|"Excede Memória"| SpillBuckets["Particionamento em Buckets (SSD NVMe / LZ4)"]
        SpillBuckets --> ExternalMerge["Out-of-Core K-Way Merge Sort"]
        ExternalMerge --> InMemJoin
    end

    subgraph Emissao_Sink["Saída e Consumo"]
        InMemJoin --> ResultBatch["RecordBatch Final Consolidado"]
        ResultBatch --> ArrowFlight["Arrow Flight IPC / Iceberg Parquet Sink"]
    end
```

---

## 4. Streaming SQL e Processamento de Eventos Complexos (CEP)

### 4.1 Semântica de Janelamento ANSI SQL Streaming

O compilador SQL do motor expande expressões declarativas em árvores físicas de operadores colunares contínuos:

*   **`TUMBLE(table, DESCRIPTOR(event_time), INTERVAL '5' MINUTE)`**: Janelas fixas disjuntas. O estado da janela é descartado imediatamente após a passagem do Watermark correspondente.
*   **`HOP(table, DESCRIPTOR(event_time), INTERVAL '1' MINUTE, INTERVAL '5' MINUTE)`**: Janelas deslizantes com sobreposição. Gerenciadas via estruturas de árvores segmentadas colunares para compartilhar agregados parciais sem recalcular elementos comuns.
*   **`CUMULATE(table, DESCRIPTOR(event_time), INTERVAL '1' HOUR, INTERVAL '1' DAY)`**: Janelas cumulativas periódicas (ex: atualização hora a hora de métricas diárias).
*   **`OVER (PARTITION BY user_id ORDER BY event_time RANGE BETWEEN INTERVAL '10' MINUTE PRECEDING AND CURRENT ROW)`**: Agregações dinâmicas contínuas apoiadas por buffers circulares baseados em arrays primitivos.

### 4.2 Pattern Matching Declarativo: `MATCH_RECOGNIZE`

Permite a detecção de sequências arbitrárias de eventos com semântica de Autômato Finito Não-Determinístico (NFA) compilado para código de máquina nativo:

```sql
SELECT *
FROM EventStream
MATCH_RECOGNIZE (
    PARTITION BY account_id
    ORDER BY event_time
    MEASURES
        START_EVENT.event_time AS start_time,
        LAST(SUSPECT.event_time) AS fraud_time,
        AVG(SUSPECT.amount) AS avg_fraud_amount
    ONE ROW PER MATCH
    AFTER MATCH SKIP PAST LAST ROW
    PATTERN (START_EVENT SUSPECT+ SPIKE)
    DEFINE
        SUSPECT AS SUSPECT.amount > 1000 AND SUSPECT.location <> START_EVENT.location,
        SPIKE AS SPIKE.amount > 5000 AND SPIKE.event_time <= LAST(SUSPECT.event_time) + INTERVAL '5' MINUTE
) AS T;
```

### 4.3 Ingestão Transacional CDC e Persistência no Apache Iceberg v2

O Stream Engine conecta fluxos de captura de dados de alteração (Debezium CDC) contendo imagens anteriores e posteriores (`before`/`after`, operações `c`, `u`, `d`, `r`) e unifica-os com cargas de histórico (*Hybrid Backfill*), sincronizando diretamente com tabelas **Apache Iceberg v2**:
*   **Merge-on-Read (MoR)**: Mutações são gravadas como novos arquivos Parquet de dados associados a arquivos de deleção baseados em posição (*Position Delete Files*) ou igualdade (*Equality Delete Files*).
*   **Controle de Concorrência Otimista (OCC)**: Commits periódicos validam se o snapshot pai foi alterado; conflitos acionam rebase automático do lote sem interromper a computação.

```mermaid
sequenceDiagram
    autonumber
    participant DB as Banco Transacional (PostgreSQL / MySQL)
    participant Deb as Conector CDC Debezium
    participant Engine as Stream Engine V4.0 (Streaming SQL)
    participant State as RocksDB State Store
    participant Iceberg as Apache Iceberg v2 (Object Storage / S3)
    participant Catalog as Iceberg REST / Nessie Catalog

    DB->>Deb: Gravação no WAL / Binlog (INSERT/UPDATE/DELETE)
    Deb->>Engine: Evento Envelope JSON/Avro com Metadados CDC (op, before, after, ts_ms)
    Engine->>State: Atualização de Estado Temporal & Resolução de Chave Primária
    Engine->>Engine: Processamento SQL (MATCH_RECOGNIZE / Janelamento Temporal)
    
    rect rgb(240, 248, 255)
        Note over Engine,Iceberg: Commit Periódico (Checkpointed Buffer)
        Engine->>Iceberg: Gravação de Data Files (Parquet Colunar com Compressão ZSTD)
        Engine->>Iceberg: Gravação de Equality / Position Delete Files (MoR)
        Engine->>Catalog: Requisição de Commit Atômico (Snapshot S_current -> S_next via OCC)
        alt Sem Conflito de Concorrência
            Catalog-->>Engine: Commit Aprovado com Sucesso
            Engine->>State: Avança Watermark e Descarta Registros Consolidados
        else Conflito de Snapshot Detectado
            Catalog-->>Engine: ConcurrencyException (OCC Conflict)
            Engine->>Engine: Re-tentativa com Rebase de Metadados
            Engine->>Catalog: Re-submissão Atômica com Snapshot Atualizado
            Catalog-->>Engine: Commit Aprovado
        end
    end
```

---

## 5. Analytics Online, Séries Temporais e Machine Learning Contínuo

### 5.1 Estimadores Estatísticos de Passagem Única

Para garantir complexidade espacial $O(1)$ por chave de partição, o motor emprega algoritmos incrementais estritamente determinísticos:

*   **Algoritmo de Welford**: Atualização de média e variância amostral em uma única passagem:
    $$M_n = M_{n-1} + \frac{x_n - M_{n-1}}{n}$$
    $$S_n = S_{n-1} + (x_n - M_{n-1})(x_n - M_n)$$
    $$\sigma^2_n = \frac{S_n}{n - 1}$$
*   **EWMA (Exponentially Weighted Moving Average)**: Média móvel exponencialmente ponderada com fator de decaimento $\alpha \in (0, 1]$:
    $$\hat{\mu}_t = \alpha x_t + (1 - \alpha) \hat{\mu}_{t-1}$$
*   **Half-Space Trees (HST)**: Árvores de partição espacial para estimativa de densidade de probabilidade em fluxos multidimensionais com isolamento contínuo de anomalias sem treinamento batch.
*   **CUSUM (Cumulative Sum Control Chart)**: Detecção rápida de alterações bruscas na média do processo:
    $$S_t^+ = \max(0, S_{t-1}^+ + x_t - (\mu_0 + K)), \quad S_t^- = \max(0, S_{t-1}^- - (x_t - (\mu_0 - K)))$$
    Alarme disparado se $S_t^+ > H$ ou $S_t^- > H$, onde $K$ é a tolerância e $H$ o limiar de decisão.

### 5.2 Otimização Convexa Online: FTRL-Proximal e Deriva com ADWIN

#### Otimizador FTRL-Proximal (Follow The Regularized Leader)
Usado para modelos lineares/logísticos esparsos online em fluxos de alta dimensionalidade (ex: predição de cliques e risco de fraude). A atualização de peso para a coordenada $i$ utiliza a acumulação de gradientes $z_{t,i}$ e a raiz das somas de gradientes ao quadrado $n_{t,i}$:

$$w_{t+1, i} = \begin{cases} 0 & \text{se } |z_{t, i}| \le \lambda_1 \\ -\left(\frac{\beta + \sqrt{n_{t, i}}}{\alpha} + \lambda_2\right)^{-1} \left(z_{t, i} - \text{sgn}(z_{t, i})\lambda_1\right) & \text{caso contrário} \end{cases}$$

Onde $\lambda_1$ induz esparsidade ($L_1$), $\lambda_2$ regularização quadrática ($L_2$), $\alpha$ a taxa de aprendizado e $\beta$ o fator de amortecimento.

#### Detector de Deriva Conceitual ADWIN (Adaptive Windowing)
O ADWIN monitora uma janela dinâmica $W$ de valores reais. Quando duas subjanelas $W_0$ e $W_1$ (com $W = W_0 \cdot W_1$, $n = |W|$, $n_0 = |W_0|$, $n_1 = |W_1|$) exibem médias distintas o suficiente para violar o limite de Hoeffding, os dados mais antigos são descartados:

$$\epsilon_{\text{cut}} = \sqrt{\frac{1}{2m} \ln\left(\frac{4n}{\delta}\right)}, \quad \text{onde } m = \frac{1}{\frac{1}{n_0} + \frac{1}{n_1}}$$

Se $|\hat{\mu}_{W_0} - \hat{\mu}_{W_1}| \ge \epsilon_{\text{cut}}$, uma quebra estrutural no fluxo é confirmada e o regressor/classificador online é notificado para resetar pesos ou adaptar sua taxa de aprendizado.

### 5.3 Séries Temporais: Suavização Exponencial Holt-Winters com Tendência Amortecida (Damped Trend)

Para projeções de demanda em tempo real considerando tendências locais amortecidas e componentes sazonais aditivos de período $m$:

$$\hat{y}_{t+h|t} = \ell_t + \left(\sum_{i=1}^h \phi^i\right) b_t + s_{t+h-m(k+1)}$$
$$\ell_t = \alpha(y_t - s_{t-m}) + (1 - \alpha)(\ell_{t-1} + \phi b_{t-1})$$
$$b_t = \beta(\ell_t - \ell_{t-1}) + (1 - \beta)\phi b_{t-1}$$
$$s_t = \gamma(y_t - \ell_{t-1} - \phi b_{t-1}) + (1 - \gamma)s_{t-m}$$

Onde $\phi \in (0, 1)$ é o parâmetro de amortecimento que previne superestimação linear de tendências em horizontes longos.

### 5.4 Algoritmos de Grafos Contínuos: TRIÈST

O TRIÈST estima a contagem global e local de triângulos em fluxos ilimitados de arestas $(u, v)$ sob orçamento fixado de memória $M$ baseado em amostragem em reservatório (*Reservoir Sampling*). A cada aresta recebida:
1. Com probabilidade $\min(1, M/t)$, a aresta é mantida no reservatório $S$.
2. Triângulos compartilhados são ponderados pelo inverso da probabilidade de co-ocorrência dos nós no reservatório, assegurando estimador não-enviesado com variância analiticamente delimitada.

### 5.5 Matrix Profile e FLUSS em Streaming

Para monitorar similaridade e pontos de transição de regime semântico (*regime shift*) em séries temporais infinitas, o motor computa o **Matrix Profile** incremental via recorrência $O(1)$ por passo temporal (algoritmo STOMP/FLUSS):

Dado o produto escalar $QT_{i, j} = \sum_{k=0}^{m-1} T_{i+k} T_{j+k}$, a transição para o novo índice $i+1, j+1$ é avaliada em tempo constante:

$$QT_{i+1, j+1} = QT_{i, j} - T_i T_j + T_{i+m} T_{j+m}$$

A distância euclidiana normalizada (z-normalized Euclidean distance) entre a subsequência atual e todas as anteriores é obtida diretamente a partir de $QT_{i+1, j+1}$, de suas médias e desvios calculados via Welford.

```mermaid
flowchart TD
    subgraph Fluxo_Entrada["Eventos Numéricos / Séries Temporais"]
        InEvent["Evento Streaming x_t (Sensor / Transação)"]
    end

    subgraph Modulo_Estatistico["Estatística e Anomalias de Passagem Única"]
        InEvent --> Welford["Algoritmo Welford (Média & Variância O(1))"]
        InEvent --> EWMA["EWMA & Filtro CUSUM (Desvio de Média)"]
        InEvent --> HST["Half-Space Trees (Densidade Espacial Multidimensional)"]
        
        EWMA --> Outliers["Score de Anomalia Instantânea"]
        HST --> Outliers
    end

    subgraph Modulo_Aprendizado_Online["Otimização Convexa & Concept Drift"]
        InEvent --> FTRL["FTRL-Proximal (Classificação / Regressão com L1/L2)"]
        FTRL --> Predicao["Predição em Tempo Real"]
        
        InEvent --> ADWIN["ADWIN (Janela Adaptativa de Hoeffding)"]
        ADWIN -->|"Delta Médias >= Epsilon_cut"| DriftTrigger["Sinal de Quebra de Regime (Concept Drift)"]
        DriftTrigger -->|"Ajuste Dinâmico de Pesos e Taxa de Aprendizado"| FTRL
    end

    subgraph Modulo_Series_e_Grafos["Estruturas Avançadas de Tempo e Topologia"]
        InEvent --> HW["Holt-Winters Damped Trend (Previsão de Demanda)"]
        InEvent --> MP["FLUSS / Matrix Profile (Recorrência O(1) de Distância)"]
        InEvent --> Triest["TRIEST (Contagem de Triângulos em Grafo com Reservatório)"]
    end
```

---

## 6. Segurança Zero-Trust e Criptografia Envelope

### 6.1 Identidade, RBAC e Políticas de Acesso Baseadas em Atributos (ABAC)

O Stream Engine opera segundo o princípio de privilégio mínimo. Cada requisição de streaming carrega um token criptografado SPIFFE/mTLS ou JWT assinado contendo asserções de identidade:
*   **RBAC (Role-Based Access Control)**: Restringe o acesso a tópicos, catálogos e tabelas virtuais por papéis bem definidos (`Ingestor`, `Analyst`, `ComplianceOfficer`, `ClusterAdmin`).
*   **ABAC (Attribute-Based Access Control)**: Avalia em tempo de execução condições dinâmicas baseadas no contexto da mensagem e do solicitante. Exemplo: um analista só pode visualizar transações de sua própria região geográfica (`request.user.region == record.region`) e durante o horário comercial.

### 6.2 Detecção e Sanitização de PII em Trânsito

Antes de qualquer evento transitar pelos operadores de agregação ou ser replicado no estado, o analisador léxico de segurança intercepta as colunas textuais:
*   **Validação Algorítmica**: Detecção de números de cartão de crédito via algoritmo de **Luhn** e identificadores fiscais brasileiros (**CPF** e **CNPJ**) através de conferência aritmética estrita de dígitos verificadores.
*   **Criptografia Preservadora de Formato (FPE - Format-Preserving Encryption)**: Algoritmo BPS ou FF1/FF3-1 baseado em cifras de bloco AES. Uma sequência de 11 dígitos (CPF) é convertida em outra sequência válida de 11 dígitos cifrada, permitindo que chaves de particionamento e filtros de integridade referencial continuem funcionando sem expor dados em claro.

### 6.3 Arquitetura de Criptografia Envelope

*   **Key Encryption Key (KEK)**: Chave mestra assimétrica mantida isolada em Módulo de Segurança de Hardware (HSM) ou gerenciador de chaves em nuvem (AWS KMS, Google Cloud KMS, Vault).
*   **Data Encryption Key (DEK)**: Chave simétrica efêmera de 256 bits gerada localmente por lote de processamento.
*   **Cifra Primária**: ChaCha20-Poly1305 ou AES-256-GCM com autenticação de dados associados (AEAD), garantindo proteção contra ataques de injeção de texto cifrado e altíssima taxa de throughput sem impacto em núcleos que não possuam instruções dedicadas AES-NI.

### 6.4 Ledger de Auditoria Imutável Baseado em Árvore de Merkle

Todas as mutações de metadados, comandos administrativos, commits de estado e alterações de permissões são registradas como folhas de uma **Árvore de Merkle contínua**:
*   Cada entrada no log contém o hash do bloco anterior ($H_{k-1}$), timestamp UTC e a assinatura digital do nó líder.
*   A raiz de Merkle consolidada é assinada a cada ciclo de checkpoint e pode ser auditada de ponta a ponta sem necessidade de carregar o histórico de dados na íntegra.

```mermaid
flowchart TD
    subgraph Borda_Seguranca["Borda de Ingestão: Autenticação & Sanitização"]
        RawMsg["Payload em Trânsito (Kafka/Socket)"] --> AuthEngine["Motor de Autenticação mTLS + ABAC Engine"]
        AuthEngine -->|"Acesso Negado"| DropSecurity["Rejeição Imediata & Log de Intrusão"]
        AuthEngine -->|"Acesso Concedido"| PIIFilter["Scanner de PII em Trânsito"]
        
        PIIFilter --> LuhnCheck{"Validador Luhn / CPF / CNPJ"}
        LuhnCheck -->|"Identificado PII"| FPE["Tokenização FPE (Format-Preserving Encryption)"]
        LuhnCheck -->|"Não-PII"| CleanRecord["RecordBatch Sanitizado"]
        FPE --> CleanRecord
    end

    subgraph Criptografia_Envelope["Camada de Criptografia Envelope"]
        KMS["KMS / HSM Remoto (Gerenciador Central de Chaves)"] -->|"Fornece KEK (Key Encryption Key)"| KeyGen["Gerador Local de DEK Efêmera"]
        KeyGen -->|"DEK em Claro (RAM Segura)"| Cipher["Cifra ChaCha20-Poly1305 AEAD"]
        KeyGen -->|"DEK Cifrada com KEK"| HeaderAttach["Gravação no Cabeçalho do Lote"]
        
        CleanRecord --> Cipher
        Cipher --> EncryptedBatch["Bloco de Dados Cifrado"]
        HeaderAttach --> EncryptedBatch
    end

    subgraph Auditoria_Imutavel["Ledger de Auditoria Imutável"]
        EncryptedBatch --> MerkleLeaf["Geração de Folha Merkle (SHA-256)"]
        MerkleLeaf --> MerkleTree["Árvore de Merkle Criptográfica Contínua"]
        MerkleTree --> RootSeal["Publicação da Raiz de Merkle nos Metadados do Checkpoint"]
    end
```

---

## 7. Resiliência, Runtime e Engenharia de Confiabilidade (SRE)

### 7.1 Checkpointing Não-Alinhado de Chandy-Lamport

Para mitigar travamentos em situações de backpressure severo, o motor introduz **Checkpoints Não-Alinhados (Unaligned Checkpoints)**:
*   Barreiras de checkpoint ultrapassam os registros represados nos buffers de canal de entrada e saída.
*   O estado do buffer de voo (*in-flight data*) é capturado e persistido junto ao estado dos operadores no RocksDB, garantindo tempo constante de commit independente da saturação das filas.

### 7.2 Backpressure Reativo Baseado na Lei de Little

A taxa de saturação e a emissão de permissões de consumo baseiam-se na relação clássica da teoria das filas (Lei de Little):

$$L = \lambda W$$

Onde:
*   $L$ é o número médio de registros contidos nos buffers internos do operador.
*   $\lambda$ é a taxa média de chegada de eventos (throughput em eventos/segundo).
*   $W$ é o tempo médio de residência de um registro dentro do pipeline de processamento.

Quando o tempo de residência $W$ cresce desproporcionalmente sem aumento de $\lambda$, o sistema infere contenção de downstream e propaga sinal de backpressure reativo (via créditos de buffer por conexões multiplexadas TCP), desacelerando os leitores nos conectores de origem.

### 7.3 Multi-Window Multi-Burn-Rate SRE Alerting

Para sistemas críticos de missão contínua, alertas baseados em queima do orçamento de erro (*error budget burn rate*) eliminam alertas falsos e asseguram detecção rápida de incidentes graves, conforme prescrito pela engenharia de confiabilidade do Google:

Um indicador de nível de serviço (SLI) com objetivo de disponibilidade $SLO = 99.9\%$ estabelece um orçamento de erro total de $U = 1 - 0.999 = 0.001$ ($0.1\%$). O fator de queima $B$ define a velocidade na qual o orçamento é consumido:

$$B = \frac{\text{Taxa de Erro Observada}}{1 - SLO}$$

Alertas são disparados somente quando duas janelas temporais paralelas (uma longa e uma curta) ultrapassam simultaneamente o fator de queima prescrito:

$$\text{Condição de Alarme} = \left(\text{BurnRate}_{W_{\text{longa}}} \ge B_{\text{alvo}}\right) \land \left(\text{BurnRate}_{W_{\text{curta}}} \ge B_{\text{alvo}}\right)$$

| Severidade | Janela Longa ($W_L$) | Janela Curta ($W_S$) | Fator de Queima ($B_{\text{alvo}}$) | Orçamento Consumido | Ação SRE |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Crítica (Page)** | 1 Hora | 5 Minutos | $14.4$ | $2\%$ do mês | Notificação imediata on-call |
| **Alta (Page)** | 6 Horas | 30 Minutos | $6.0$ | $5\%$ do mês | Notificação imediata on-call |
| **Média (Ticket)** | 1 Dia (24h) | 2 Horas | $3.0$ | $10\%$ do mês | Abertura de ticket prioritário |
| **Baixa (Ticket)** | 3 Dias (72h) | 6 Horas | $1.0$ | $10\%$ em 3 dias | Investigação em horário comercial |

---

## 8. Guia de Uso Programático e Referência de APIs Públicas

### 8.1 API de Cluster e Consenso (`StreamClusterClient`)

A interface pública de governança orquestra a submissão de topologias, eleição e monitoramento do quórum Raft:

```java
package com.streamengine.v4.cluster;

import com.streamengine.v4.cluster.model.*;
import java.util.concurrent.CompletableFuture;

/**
 * Cliente de governança e orquestração do cluster Raft.
 */
public interface StreamClusterClient extends AutoCloseable {
    /**
     * Submete uma topologia compilada para o quórum de líderes do cluster.
     * Operação linearizável com garantia de consenso Raft.
     */
    CompletableFuture<TopologySubmissionResult> submitTopology(CompiledTopology topology);

    /**
     * Consulta o estado consolidado de membros do cluster através do protocolo SWIM.
     */
    ClusterMembershipView getLiveClusterView();

    /**
     * Força a transferência graciosa de liderança do nó local para outro membro.
     */
    CompletableFuture<Void> transferLeadership(NodeId targetNode);

    /**
     * Aciona manualmente a consolidação de snapshot e corte de logs Raft.
     */
    CompletableFuture<SnapshotMetadata> triggerSnapshot();

    /**
     * Registra listener para notificações de mudança de liderança e partições.
     */
    void addClusterMembershipListener(ClusterEventListener listener);

    /**
     * Consulta métricas de saúde e latência de replicação de cada seguidor.
     */
    CompletableFuture<ReplicationMetrics> getReplicationLagMetrics();
}
```

### 8.2 API do Motor Vetorizado Colunar (`VectorBatchProcessor`)

Permite a manipulação direta de lotes de registros Apache Arrow off-heap com garantias de zero-copy:

```java
package com.streamengine.v4.columnar;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;

/**
 * Motor de execução de operadores vetorizados off-heap.
 */
public interface VectorBatchProcessor {
    /**
     * Executa projeções e filtros SIMD sobre o lote de entrada sem deserialização.
     * Retorna um vetor de seleção que indexa os registros qualificados.
     */
    SelectionVector evaluatePredicate(VectorSchemaRoot root, CompiledPredicate predicate);

    /**
     * Executa junção hash vetorizada (Grace Hash Join) entre dois streams colunares.
     */
    VectorSchemaRoot executeHashJoin(
        VectorSchemaRoot probeBatch, 
        VectorSchemaRoot buildBatch, 
        JoinCondition condition, 
        BufferAllocator allocator
    );

    /**
     * Materializa tardiamente as colunas projetadas com base no SelectionVector resultante.
     */
    VectorSchemaRoot lateMaterialize(VectorSchemaRoot root, SelectionVector selectionVector);

    /**
     * Executa agregação colunar SIMD acumulando somas, médias e contagens em vetores densos.
     */
    VectorSchemaRoot aggregateVectorized(VectorSchemaRoot root, AggregationSpecification spec);

    /**
     * Descarrega lote colunar para arquivo de transbordo (spill) em disco com compressão LZ4.
     */
    SpillFileReference spillBatchToDisk(VectorSchemaRoot root, Path directory);
}
```

### 8.3 API de Streaming SQL e CEP (`StreamingSqlContext`)

Ponto de entrada unificado para execução de consultas declarativas com janelas temporais e autômatos de eventos:

```java
package com.streamengine.v4.sql;

import com.streamengine.v4.sql.model.ExecutionPlan;
import com.streamengine.v4.sql.model.StreamTable;
import com.streamengine.v4.sql.model.SqlExecutionHandle;

/**
 * Contexto de execução e compilação de Streaming SQL e CEP.
 */
public interface StreamingSqlContext {
    /**
     * Registra uma tabela virtual contínua mapeada para um conector de entrada.
     */
    void registerStream(String tableName, StreamTable streamTable);

    /**
     * Analisa, otimiza e compila uma instrução SQL streaming (TUMBLE/HOP/MATCH_RECOGNIZE).
     */
    ExecutionPlan compileSql(String sqlQuery);

    /**
     * Inicia a execução do plano compilado atrelando-o ao runtime do motor.
     */
    SqlExecutionHandle execute(ExecutionPlan plan);

    /**
     * Remove o registro de um stream ativo e cancela submissões vinculadas.
     */
    void unregisterStream(String tableName);

    /**
     * Valida sintaticamente e semanticamente uma expressão SQL sem alocar recursos físicos.
     */
    ValidationReport validateSql(String sqlQuery);
}
```

### 8.4 API de Machine Learning Online (`OnlineModelService`)

Gerencia o treinamento incremental de modelos e a inferência de anomalias com verificação de deriva conceitual:

```java
package com.streamengine.v4.analytics;

/**
 * Serviço de Machine Learning contínuo e detecção estatística.
 */
public interface OnlineModelService {
    /**
     * Atualiza os pesos do regressor FTRL-Proximal com um novo vetor de características.
     */
    void updateFtrlWeights(double[] features, double label);

    /**
     * Obtém a predição atual com base nos pesos vigentes e regularização L1/L2.
     */
    double predict(double[] features);

    /**
     * Avalia se a série temporal univariada monitorada pelo ADWIN sofreu deriva conceitual.
     */
    boolean checkConceptDrift(double metricValue);

    /**
     * Calcula o score de anomalia contínua baseado no estimador de densidade Half-Space Trees.
     */
    double calculateAnomalyScore(double[] point);

    /**
     * Atualiza o modelo de amortecimento sazonal Holt-Winters e projeta h passos à frente.
     */
    double[] forecastHoltWinters(double observation, int horizonSteps);

    /**
     * Insere nova aresta no estimador contínuo de subgrafos TRIEST.
     */
    void observeGraphEdge(long sourceNodeId, long targetNodeId);

    /**
     * Retorna a estimativa instantânea global do número de triângulos no grafo de streaming.
     */
    long getEstimatedGlobalTriangles();
}
```

### 8.5 API de Segurança Zero-Trust e Criptografia Envelope (`ZeroTrustContext`)

Provedor central de criptografia em trânsito, tokenização e auditoria:

```java
package com.streamengine.v4.security;

import java.nio.ByteBuffer;
import java.security.PublicKey;

/**
 * Provedor de operações criptográficas Zero-Trust e tokenização.
 */
public interface ZeroTrustContext extends AutoCloseable {
    /**
     * Cifra um buffer colunar utilizando a chave efêmera de dados (DEK) e ChaCha20-Poly1305.
     */
    EncryptedPayload encryptRecordBatch(ByteBuffer plainBytes, String associatedData);

    /**
     * Decifra payload restaurando o Arrow RecordBatch original em memória protegida.
     */
    ByteBuffer decryptRecordBatch(EncryptedPayload payload, String associatedData);

    /**
     * Aplica cifra preservadora de formato (FPE) sobre sequências numéricas (CPF/Cartão).
     */
    String tokenizeFormatPreserving(String plainText, String tweak);

    /**
     * Reverte a tokenização FPE recuperando o valor original sob privilégio auditado.
     */
    String detokenizeFormatPreserving(String cipherText, String tweak);

    /**
     * Insere uma nova entrada no ledger de auditoria imutável baseado em Merkle Tree.
     */
    MerkleAuditReceipt recordAuditEntry(AuditAction action, String subject, String resource);

    /**
     * Gera prova de inclusão criptográfica de um registro específico no checkpoint vigente.
     */
    MerkleInclusionProof proveAuditInclusion(long sequenceNumber);
}
```

### 8.6 Exemplo Completo de Pipeline End-to-End

O exemplo abaixo demonstra a instanciação integrada de um pipeline produtivo com segurança Zero-Trust, ingestão CDC, janelamento colunar e emissão para data lake Apache Iceberg:

```java
package com.streamengine.v4.example;

import com.streamengine.v4.cluster.StreamClusterClient;
import com.streamengine.v4.cluster.StreamClusterClientBuilder;
import com.streamengine.v4.sql.StreamingSqlContext;
import com.streamengine.v4.sql.StreamingSqlContextFactory;
import com.streamengine.v4.sql.model.StreamTable;
import com.streamengine.v4.security.SecurityPolicy;
import com.streamengine.v4.security.ZeroTrustContext;

/**
 * Pipeline de Produção: Detecção de Fraude e Materialização no Iceberg Lakehouse.
 */
public class ProductionPipelineApplication {
    public static void main(String[] args) throws Exception {
        // 1. Inicialização do Contexto Zero-Trust e Criptografia Envelope
        ZeroTrustContext securityContext = ZeroTrustContext.builder()
            .withSpiffeIdentity("spiffe://streamengine.prod/pipeline/fraud-detector")
            .withKmsKeyUri("vault://keys/prod-streaming-kek-v4")
            .withFpeFormatPreservingEncryption(true)
            .build();

        // 2. Conexão ao Cluster Distribuído e Resolução do Líder Raft
        try (StreamClusterClient clusterClient = StreamClusterClientBuilder.create()
                .withSeedNodes("10.0.1.10:9092", "10.0.1.11:9092", "10.0.1.12:9092")
                .withSecurity(securityContext)
                .build()) {

            // 3. Configuração do Contexto SQL Streaming
            StreamingSqlContext sqlContext = StreamingSqlContextFactory.create(clusterClient);

            // 4. Registro de Streams de Entrada (Transações CDC via Debezium)
            sqlContext.registerStream("TransactionsCDC", 
                StreamTable.fromConnector("kafka-cdc-source")
                    .withTopic("db.cdc.financial.transactions")
                    .withWatermarkStrategy("event_time", "INTERVAL '5' SECOND")
            );

            // 5. Compilação da Consulta com MATCH_RECOGNIZE e Janela Hop
            String complexSql = 
                "SELECT \n" +
                "    T.account_id, \n" +
                "    T.start_time, \n" +
                "    T.fraud_time, \n" +
                "    T.avg_fraud_amount \n" +
                "FROM TransactionsCDC \n" +
                "MATCH_RECOGNIZE ( \n" +
                "    PARTITION BY account_id \n" +
                "    ORDER BY event_time \n" +
                "    MEASURES \n" +
                "        A.event_time AS start_time, \n" +
                "        LAST(B.event_time) AS fraud_time, \n" +
                "        AVG(B.amount) AS avg_fraud_amount \n" +
                "    ONE ROW PER MATCH \n" +
                "    PATTERN (A B+ C) \n" +
                "    DEFINE \n" +
                "        B AS B.amount > 2500 AND B.location <> A.location, \n" +
                "        C AS C.amount > 10000 \n" +
                ") AS T";

            var executionPlan = sqlContext.compileSql(complexSql);

            // 6. Submissão ao Cluster com Resiliência e Failover por Região
            var handle = sqlContext.execute(executionPlan);
            
            System.out.println("Pipeline de Alta Performance em Execução. Topologia ID: " + handle.getTopologyId());
            handle.awaitTermination();
        }
    }
}
```

---

## 9. Matriz de Parâmetros e Calibração Industrial do Sistema

A tabela normativa a seguir estipula as faixas operacionais e valores nominais para os ambientes de homologação e produção:

| Domínio | Parâmetro de Configuração | Tipo | Valor Padrão | Faixa Recomendada | Descrição Técnica |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `cluster` | `raft.election.timeout.min.ms` | Inteiro | `150` | `100 - 300` | Limite inferior para timeout de eleição aleatório no Raft |
| `cluster` | `raft.election.timeout.max.ms` | Inteiro | `300` | `200 - 600` | Limite superior para timeout de eleição aleatório no Raft |
| `cluster` | `raft.heartbeat.interval.ms` | Inteiro | `50` | `20 - 100` | Frequência de emissão de batimentos cardíacos pelo líder |
| `cluster` | `raft.max.append.entries.batch` | Inteiro | `2048` | `512 - 8192` | Quantidade máxima de entradas de log por requisição IPC |
| `cluster` | `swim.lifeguard.suspect.mult` | Float | `3.0` | `2.5 - 5.0` | Multiplicador de período de suspeição SWIM Lifeguard |
| `cluster` | `swim.probe.interval.ms` | Inteiro | `1000` | `500 - 3000` | Período de envio de pings diretos entre nós |
| `cluster` | `phi.accrual.threshold` | Double | `8.0` | `8.0 - 12.0` | Limiar probabilístico $\Phi$ para declaração de falha |
| `columnar` | `arrow.allocator.arena.size.mb` | Inteiro | `64` | `32 - 256` | Tamanho do bloco base contíguo na Buddy Arena Off-Heap |
| `columnar` | `arrow.recordbatch.max.rows` | Inteiro | `65536` | `8192 - 131072` | Número máximo de linhas por lote colunar |
| `columnar` | `vector.simd.bitwidth` | Inteiro | `512` | `256 ou 512` | Largura de instrução SIMD do processador (AVX2/AVX-512) |
| `columnar` | `spill.lz4.compression.level` | Inteiro | `1` | `1 - 3` | Nível de compressão rápida para descarte em disco NVMe |
| `analytics` | `ftrl.alpha` | Double | `0.05` | `0.01 - 0.1` | Taxa de aprendizado primária $\alpha$ no FTRL-Proximal |
| `analytics` | `ftrl.beta` | Double | `1.0` | `0.5 - 2.0` | Fator de amortecimento $\beta$ no FTRL-Proximal |
| `analytics` | `ftrl.lambda1` | Double | `0.1` | `0.01 - 1.0` | Fator de esparsidade $L_1$ no FTRL-Proximal |
| `analytics` | `ftrl.lambda2` | Double | `1.0` | `0.1 - 10.0` | Fator de regularização quadrática $L_2$ no FTRL-Proximal |
| `analytics` | `adwin.delta` | Double | `0.002` | `0.001 - 0.01` | Parâmetro de confiança $\delta$ no limite de Hoeffding |
| `analytics` | `matrixprofile.window.m` | Inteiro | `128` | `32 - 1024` | Comprimento da subsequência para perfil de matriz |
| `security` | `crypto.envelope.cipher` | String | `ChaCha20-Poly1305` | `AES-GCM / ChaCha` | Cifra de bloco/fluxo para criptografia de payload |
| `security` | `crypto.dek.rotation.interval.records` | Inteiro | `1000000` | `100k - 5M` | Frequência de renovação de chaves efêmeras de lote |
| `security` | `pii.scanner.fpe.radix` | Inteiro | `10` | `10 ou 62` | Base numérica para preservação de formato em CPFs |
| `security` | `merkle.hash.algorithm` | String | `SHA-256` | `SHA-256 / BLAKE3` | Função hash criptográfica para a árvore de auditoria |
| `state` | `rocksdb.block.cache.size.mb` | Inteiro | `2048` | `1024 - 16384` | Memória de cache para blocos de dados de estado |
| `state` | `rocksdb.write.buffer.size.mb` | Inteiro | `128` | `64 - 512` | Tamanho de cada MemTable antes de flush para SST |
| `state` | `checkpoint.interval.ms` | Inteiro | `10000` | `1000 - 60000` | Intervalo temporal nominal entre checkpoints globais |
| `runtime` | `pipeline.unaligned.checkpoint` | Booleano | `true` | `true / false` | Habilita ultrapassagem de barreiras em buffers represados |
| `runtime` | `queue.spsc.ringbuffer.capacity` | Inteiro | `32768` | `4096 - 65536` | Capacidade das filas de anel circular sem bloqueio |
| `telemetry` | `sre.burnrate.critical.target` | Double | `14.4` | `10.0 - 20.0` | Fator de queima para disparo de alertas de página crítica |
| `telemetry` | `sre.burnrate.high.target` | Double | `6.0` | `4.0 - 8.0` | Fator de queima para alerta de alta severidade |
| `sink` | `iceberg.commit.retry.max` | Inteiro | `10` | `5 - 20` | Tentativas de rebase otimista em caso de conflito OCC |
| `sink` | `iceberg.target.file.size.mb` | Inteiro | `512` | `128 - 1024` | Tamanho ótimo de arquivo Parquet gerado pelo sink |

---

## 10. Procedimentos Operacionais e Runbooks de Engenharia (SRE)

### 10.1 Procedimento de Mitigação de Partição de Rede e Split-Brain

1. **Detecção de Isolamento de Nós**: O monitor SWIM sinaliza elevação de $\Phi \ge 10.0$ em mais de $30\%$ dos nós adjacentes.
2. **Avaliação Automática de Quórum Raft**: O nó líder verifica imediatamente se consegue obter confirmações de batimento cardíaco da maioria estrita do cluster ($Q = \lfloor N/2 \rfloor + 1$).
3. **Despromoção Proativa**: Caso o líder perca a confirmação da maioria por tempo superior a `raft.heartbeat.interval.ms * 3`, ele abdica voluntariamente da liderança e transiciona para o estado `Follower`, congelando a aceitação de novas mutações transacionais para impedir escritas divergentes.
4. **Isolamento de Região**: O JobManager aciona o *Pipelined Region Failover*, suspendendo os operadores da partição desconectada e reencaminhando as fontes de dados para instâncias ativas nos nós que mantiveram o quórum.

### 10.2 Runbook de Recuperação de Checkpoint Corrompido

1. Identificar o identificador do checkpoint afetado via logs de telemetria estruturados (`checkpoint_id`).
2. Consultar o ledger de auditoria Merkle para validar a integridade da raiz de hash assinada:
   $$\text{MerkleRoot}_{\text{esperado}} \stackrel{?}{=} \text{ComputeRoot}(\text{Manifest}_{\text{checkpoint}})$$
3. Se o hash divergir, o sistema automaticamente invalida o snapshot local corrompido e rebobina para o checkpoint imediatamente anterior garantido ($CP_{k-1}$).
4. Os conectores de leitura (Kafka/CDC) são instruídos a redefinir seus offsets para as posições registradas em $CP_{k-1}$, retomando a deduplicação de chaves transacionais por meio do estado do RocksDB.

---
**Fim da Especificação Técnica V4.0 — Stream Engine Industrial Framework**
