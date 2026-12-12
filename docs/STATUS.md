# Estado do projeto: o que está pronto e o que falta

Este arquivo lista cada pendência, o motivo de estar aberta e o que é preciso para fechá-la.

## Verificado automaticamente (`python3 tools/check_all.py`)
- Vetores FNV-1a, coerência de versões (Cargo, npm, chart, pyproject), chart Helm (renderização nos modos ligado e desligado).
- Contratos OpenAPI x clientes Python e TypeScript; dados NDJSON x schemas; links e comandos da documentação x CLI.
- SDK Python (testes com servidor HTTP local e motor simulado) e cliente TypeScript (`node --test`).

## Código Rust não compilado (validação: CI do GitHub)
Nenhuma mudança em Rust foi compilada. Mudanças em `src/`: FFI com `catch_unwind`, subcomandos `serve`, `platform`
(`--follow`, `--listen`, `--max-connections`) e `kafka-platform`, autenticação Bearer, `serve --data-dir` (jobs
persistentes e execução), cancelamento de jobs, limite de tentativas de autenticação e a entrada de socket.
**Para validar:** publicar a branch e acompanhar a aba Actions (fmt, clippy com `-D warnings`, testes, MSRV, `cargo check --features kafka`).

## Bloqueado por ferramenta ou rede deste ambiente
- `cargo build/test/clippy/fmt` e `cargo check --features kafka` (sem toolchain Rust).
- Binding Go (`go vet`, cgo): sem compilador Go.
- `helm lint` e `terraform validate`: sem as ferramentas. A renderização do chart é aproximada.
- Kafka com broker real: exige librdkafka (CMake) e um broker.
- TLS dentro do processo: exige dependências novas, o que altera o `Cargo.lock` (só o `cargo` atualiza).

## Limites de produto (decisões de arquitetura registradas)
- O processo HTTP não tem TLS: o TLS é feito pelo proxy (compose: serviço `tls`; Helm: Ingress).
- `serve` atende conexões em série e executa jobs `ndjson` um por vez (worker sequencial).
- `platform --listen` aceita conexões em sequência; cada uma é um lote com janelas próprias.
- Jobs `ndjson` exigem `--data-dir`; sem ele ficam em `queued`.
- Cancelar um job em execução para a fonte, mas não interrompe o pipeline imediatamente.
- O chart Helm é o caminho de implantação suportado; `deploy/k8s/` é um exemplo mínimo.

## Candidatos pesquisados (roadmap, ainda não implementados)
- **Geradores de cliente de terceiros** (`openapi-typescript` no npm, `datamodel-code-generator` no pip): cobrem mais do OpenAPI que o gerador interno, mas exigem instalação e rede. Úteis quando o CI puder baixar pacotes.
Pesquisa de padrões de stream processing (DLQ e side outputs de Apache Flink, tratamento de dados ruins):
- **Side output de eventos atrasados** em arquivo próprio (`--late-output`), para reprocessamento posterior.
- **DLQ com roteamento por classe de erro**: implementada offline em `tools/ndjson_dlq.py` (com replay pela linha original). A versão dentro do motor, em Rust, ainda é candidata.
- O side output de atrasados e a DLQ dentro do motor exigem mudanças em Rust e devem ser validados pelo CI antes de entrar.

