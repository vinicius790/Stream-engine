# Contribuindo

## Verificação local (o que a CI espera)
```bash
cargo fmt --all -- --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --all-targets --locked
cargo test --doc --locked
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --locked
python tools/verify_vectors.py
```
Opcional: `cargo bench --no-run --locked` e `scripts/smoke.sh` (ou `pwsh scripts/smoke.ps1`). A CI também executa os testes no MSRV Rust 1.85.

## Convenções
- `cargo fmt`; zero warnings de clippy.
- Erros da biblioteca via `StreamError` (`thiserror`).
- Código síncrono: não introduza runtime async sem discussão prévia.
- Docs e comentários em português; nomes de API em inglês.
- Nova dependência exige justificativa no PR e uso real no código.
- Integrações externas devem ser opcionais por feature real; não adicione flags vazias nem faça o núcleo depender de clientes de serviços.
- Conectores devem documentar semântica de offset, retries, idempotência, autenticação e recuperação; testes locais de simulação não comprovam interoperabilidade externa.
- Atualize `CHANGELOG.md` (seção Unreleased).

## Exemplos
1. Crie `examples/<nome>.rs` com doc-comment no topo (o que demonstra + comando).
2. Use a API pública real (`stream_engine::...`), de forma determinística, sem rede e rápida.
3. Adicione a linha em `examples/README.md`.
4. Se simular algo que não existe em `src/`, diga isso explicitamente.

## Regras de documentação
- Toda API citada precisa existir em `src/` (faça grep antes de escrever).
- Status só com evidência: arquivo de código e teste. Use ✅ existe, 🟡 existe com limite, 🗺️ não existe.
- Não afirme exactly-once, distribuído ou paralelo fora do escopo real (ver README, seção Garantias).
- Não publique números de desempenho sem comando e ambiente reproduzíveis.
- Não duplique tabelas longas: referencie o README.

## Checklist de PR
- [ ] fmt, clippy `-D warnings`, `cargo test --all-targets`, `cargo test --doc`, `verify_vectors.py`
- [ ] Docs afetadas atualizadas (README, ARQUITETURA, FLINK_PARITY) e CHANGELOG

## Verificações locais (sem compilador)
```bash
python3 tools/check_all.py
```
Roda vetores, coerência de implantação, contratos OpenAPI x clientes, testes do SDK Python e do cliente TypeScript.
Rust (`cargo fmt --check`, `cargo clippy -D warnings`, `cargo test`), Go (`go vet`), `helm lint` e `terraform validate` rodam no CI.
