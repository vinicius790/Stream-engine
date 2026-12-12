# PLANO MESTRE ÔMEGA V5: do motor de streams à plataforma de dados em tempo real (`02-03-stream-engine`)

> Este plano continua os planos V3 ("Extraordinário") e V4 ("Supremo"). Esses dois planos ampliaram o motor para os lados: cluster, colunar, analytics, segurança e conectores. O V5 cobre o que falta para virar plataforma:
> - **semântica verificável**: simulação determinística e verificação de modelos;
> - **computação incremental**;
> - **linguagem de UDFs com sandbox**;
> - **armazenamento próprio**: formato colunar, compressão e object store;
> - **plano de controle**: REST, jobs declarativos e estado consultável;
> - **domínios de aplicação**: geo, vetores, séries temporais, feature store, alertas, texto e CRDTs.
>
> Tudo isso sem dependências novas, sem rede e sem `unsafe`.

## 0. Princípios inegociáveis

| # | Princípio | Consequência prática |
|---|---|---|
| P1 | **Determinismo** | Relógio e sementes são injetados. A mesma entrada e a mesma semente produzem a mesma saída, o que permite replay e simulação. |
| P2 | **Memória limitada** | Toda estrutura que cresce com a entrada tem um teto configurável e um erro tipado quando ele estoura. |
| P3 | **Zero `unsafe`, zero `panic` em caminhos de entrada** | Os erros são `Result` com enums `thiserror` em cada módulo. |
| P4 | **Isolamento de módulos** | Cada frente V5 é um módulo autocontido (`crate::<mod>` e `std` apenas), que pode ser verificado sozinho. As pontes com o núcleo ficam para a fase Ω2. |
| P5 | **Sem dependências novas** | Usa somente std, serde, serde_json, thiserror, crc32fast, bincode, toml e tracing, que já estão travados no `Cargo.lock`. |
| P6 | **Honestidade** | Nenhum resultado é declarado sem ser medido. O que não foi executado aparece como "verificado por tipo" e não como "testado". |

## 1. Arquitetura-alvo V5 (camadas)

```text
┌──────────────────────────── Plano de controle ────────────────────────────┐
│ rest (HTTP/1.1 + Prometheus) · jobspec (TOML→DAG) · queryable (estado)    │
├──────────────────────────── APIs de programação ──────────────────────────┤
│ api (DataStream tipado + executor multi-thread) · udf (VM com fuel)       │
│ incremental (DBSP / Z-sets) · router (pub/sub com curingas)               │
├──────────────────────────── Domínios ─────────────────────────────────────┤
│ geo · vector (HNSW) · timeseries · feature_store · alerting · text · stats │
│ crdt · adaptive (PID, hot keys, local-global)                             │
├──────────────────────────── Armazenamento ────────────────────────────────┤
│ format (colunar SEF) · compression (LZ, Gorilla, varint) · objstore (CAS) │
│ mvcc (versões + snapshot isolation)                                       │
├──────────────────────────── Garantias ────────────────────────────────────┤
│ sim (simulação determinística) · verify (model checking) · testkit (PBT)  │
└──────────── núcleo existente: pipeline · operator · state · checkpoint ───┘
```

## 2. Catálogo das 24 frentes (um agente por frente, em paralelo)

Cada frente entrega:
- `src/<mod>/` com documentação completa e testes unitários;
- `tests/<mod>.rs`;
- `examples/<mod>_demo.rs`.

**Critério comum de aceite:**
- harness `--module <mod>` limpo, sem erros;
- clippy `-D warnings` limpo;
- rustfmt aplicado;
- tetos de memória documentados.

| WS | Módulo | Entregas principais | Critérios específicos |
|---|---|---|---|
| Ω01 | `api` | `DataStream<T>` tipado: map, filter, flat_map, key_by, reduce, janelas tumbling e union. Também traz o grafo lógico, o encadeamento de operadores e um `LocalExecutor` multi-thread com canais limitados (backpressure), particionamento por hash, watermark mínimo entre as entradas e barreiras. | Execução determinística com paralelismo 1. Mesmo resultado lógico com paralelismo N. Sem deadlock com canais de capacidade 1. |
| Ω02 | `sim` | PRNG semeado, relógio virtual, fila de eventos. A rede simulada aplica atraso, perda, reordenação e partição. O disco simulado aplica escrita rasgada e perda de fsync. Replay por semente. | A mesma semente gera o mesmo traço, byte a byte. As falhas injetadas são reprodutíveis. |
| Ω03 | `verify` | Verificador de modelos de estado explícito (BFS com hash de estado, invariantes, contraexemplo mínimo). Modelos: alinhamento de barreiras Chandy-Lamport, sink 2PC e monotonicidade de watermark. | Encontra o contraexemplo de um modelo deliberadamente defeituoso. Os modelos corretos passam dentro do limite de estados. |
| Ω04 | `incremental` | Z-sets (multiconjuntos com pesos), integrar e diferenciar, operadores incrementais lineares (map, filter), join bilinear, distinct, aggregate e views materializadas. | O resultado incremental é igual ao recomputado do zero (propriedade testada). |
| Ω05 | `udf` | Lexer, parser, verificação de tipos, compilação para bytecode e VM de pilha com *fuel* e limite de memória, mais builtins seguros (matemática, strings, datas). | Laços infinitos esgotam o fuel em vez de travar. Erros de tipo são pegos antes da execução. |
| Ω06 | `compression` | Varint/zigzag, delta-of-delta, XOR de floats estilo Gorilla, RLE, bit-packing e bloco LZ77 com quadro e CRC32. | Ida e volta sem perda. Entrada corrompida gera erro e nunca panic. A descompressão tem teto contra bombas. |
| Ω07 | `objstore` | Trait `ObjectStore` com put, get, list, delete, put condicional por etag e multipart. Implementações local (rename atômico) e em memória com falhas. Chunk store endereçado por conteúdo, com refcount e GC, para checkpoints incrementais. | Deduplicação de blocos idênticos. GC nunca apaga um bloco referenciado. |
| Ω08 | `rest` | Servidor HTTP/1.1 mínimo (std::net), roteador, JSON, endpoints `/health`, `/jobs` e `/metrics` (Prometheus) e cliente de teste. | Limites de cabeçalho, corpo e tempo. Bind padrão em 127.0.0.1. Parser robusto a lixo. |
| Ω09 | `jobspec` | Job declarativo em TOML convertido num DAG validado (ciclos, aridade, tipos), exportação DOT e Mermaid e interpretador sobre registros em memória. | Specs inválidas dão erros com caminho preciso. A saída DOT é estável. |
| Ω10 | `adaptive` | Controlador PID para tamanho de lote e latência alvo, detecção de chaves quentes (Space-Saving), *salting* de chave com agregação local-global e métricas de skew. | O PID converge num modelo simulado. A agregação local-global é igual à agregação direta. |
| Ω11 | `feature_store` | Features versionadas, consulta *as-of* com correção point-in-time, TTL, visões online e offline e geração de conjunto de treino sem vazamento. | Nenhuma feature do futuro em nenhuma consulta (propriedade testada). |
| Ω12 | `vector` | Índice HNSW em streaming (inserir, buscar, remover com tombstone), métricas cosseno, L2 e produto escalar, baseline por força bruta e join kNN. | Recall@10 comparado ao força bruta num conjunto determinístico. |
| Ω13 | `geo` | Geohash (codificar, decodificar, vizinhos), haversine, bounding boxes, ponto em polígono (geofence), índice em grade, join espacial e estatísticas de trajetória. | Casos de borda nos polos, no antimeridiano e em polígonos côncavos. |
| Ω14 | `testkit` | Motor de testes por propriedades com geradores e *shrinking*, PRNG determinístico, harness de operador (eventos e watermarks entram, saídas são coletadas) e golden files. | O shrinking chega ao contraexemplo mínimo em casos conhecidos. |
| Ω15 | `timeseries` | Reamostragem e OHLC, preenchimento de lacunas, interpolação linear e LOCF, join *as-of*, EWMA, z-score e CUSUM (mudança de regime). | Timestamps fora de ordem são tratados. Resultados batem com o cálculo manual. |
| Ω16 | `format` | Formato colunar SEF: row groups, column chunks, codificações plain, dicionário e RLE, estatísticas min/max, rodapé com CRC, leitor com projeção e *predicate pushdown*. | Ida e volta. Arquivo truncado ou corrompido é detectado. O pushdown pula row groups. |
| Ω17 | `mvcc` | Store chave-valor com versões, snapshots por timestamp de leitura, isolamento por snapshot, detecção de conflito escrita-escrita e GC de versões antigas. | Leitores nunca veem escrita parcial. O GC respeita os snapshots ativos. |
| Ω18 | `queryable` | Registro de estados nomeados, consultas somente leitura sobre snapshot, protocolo de linhas via TCP (localhost) e cliente. | Requisições malformadas e linhas gigantes são rejeitadas com erro. |
| Ω19 | `alerting` | Motor de regras: limiar, taxa de variação, ausência de evento (*dead-man switch*), supressão e deduplicação, histerese e escalonamento. | Sem tempestade de alertas, com supressão testada. Tempo injetado. |
| Ω20 | `crdt` | G-Counter, PN-Counter, OR-Set, LWW-Register, MV-Register e merge de mapas para estado ativo-ativo. | Merge comutativo, associativo e idempotente (propriedades testadas). |
| Ω21 | `text` | Tokenizador, n-gramas, TF-IDF em streaming, termos em alta com decaimento e MinHash/LSH para quase-duplicatas. | Similaridade de Jaccard estimada dentro do erro esperado. |
| Ω22 | `stats` | Welford (média e variância), quantis online (P² e Greenwald-Khanna), amostragem por reservatório (Algoritmo L) e histograma exponencial DGIM para janelas deslizantes. | Erros dentro dos limites teóricos documentados. |
| Ω23 | `router` | Roteamento por conteúdo e pub/sub com trie de tópicos com curingas `+`/`#` (estilo MQTT), fan-out, filas por assinante com limite e política de descarte. | Matching correto de curingas e filas sempre limitadas. |
| Ω24 | `docs/guide` | Guia do usuário do núcleo estável: primeiros passos, conceitos, tempo e watermarks, janelas, estado e WAL, checkpoints e exatamente-uma-vez, operação. | Todos os nomes de API citados existem no código. |

## 3. Fases

| Fase | Nome | Conteúdo | Saída |
|---|---|---|---|
| Ω0 | Isolamento | Harness `--module` (crate mínima por módulo), regras dos agentes e mapa de propriedade de arquivos. | Agentes que não se pisam. |
| Ω1 | Construção paralela | As 24 frentes acima, cada uma limpa no harness isolado. | 23 módulos e um guia. |
| Ω2 | Integração | Registrar módulos no `lib.rs`. Pontes `api`↔`pipeline`, `objstore`↔`checkpoint`, `compression`↔`state::durable`, `udf`↔`sql`, `rest`↔`metrics`. | Crate única compilando com tudo. |
| Ω3 | Endurecimento V3/V4 | Revisar `analytics`, `cluster`, `columnar`, `security`, `connector`, `sql`, `runtime` e `telemetry`: avisos, clippy, tetos de memória e testes. **Só depois que a edição externa em curso nesses diretórios terminar.** | Clippy `-D warnings` no crate inteiro. |
| Ω4 | Portões da 1.0 | `cargo fmt`, `check`, `test`, `test --doc`, `clippy`, `doc` e pacote AC. **Exigem linker (MSVC Build Tools ou equivalente) para executar.** | Tag `v1.0.0` somente se tudo passar de verdade. |

## 4. Horizonte além da V5

- Modo distribuído real: rede TCP entre TaskManagers, com o protocolo de `cluster/` sobre `sim/` primeiro.
- Checkpoints não alinhados e *changelog state backend*.
- Planejador SQL de custo usando estatísticas do `format/`.
- Execução vetorizada do `api` sobre `columnar/`.
- Fuzzing contínuo dos parsers (`udf`, `rest`, `jobspec`, `format`) com o `testkit`.
- Especificação TLA+ completa dos modelos do `verify/`.
