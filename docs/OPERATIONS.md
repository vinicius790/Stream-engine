# Operação — runbook

## Superfícies e o que cada uma expõe

| Comando | Rotas | Métricas | Implantado por |
|---|---|---|---|
| `stream-engine serve` | `/health`, `/metrics`, `/jobs`, `/jobs/{id}`, `/jobs/{id}/cancel` | só HTTP (`stream_engine_rest_*`) | Helm, Kubernetes, Dockerfile (CMD padrão) |
| `stream-engine platform` | `/health`, `/metrics`, `/state/{key}` | motor + HTTP | `docker-compose.prod.yml` (profile `pipeline`) |

**Pipeline em Kubernetes:** com `pipeline.enabled: true` no chart Helm, o comando `platform` roda como Deployment próprio (Service e NetworkPolicy na porta 9090). Assim, os alertas de motor (checkpoints, sink, atrasos) passam a ter fonte. Esse pipeline processa o arquivo NDJSON em `pipeline.input` (volume persistente `/data`) e mantém o plano de controle no ar. Com `pipeline.follow: true` (padrão), ele continua lendo o arquivo enquanto ele cresce (modo follow). Com `serve` apenas (padrão), os alertas de motor ficam silenciosos, e os de REST funcionam.

## Alertas

| Alerta | Severidade | Significado | Ação |
|---|---|---|---|
| `StreamEngineDown` | critical | O alvo não responde ao scrape de `/metrics` por 2 min. | Ver `kubectl get pods` e os logs. Confirmar que o processo subiu: sem token em endereço não-loopback ele recusa iniciar. Confirmar que o Prometheus tem o rótulo `stream-engine.io/access: "true"` (NetworkPolicy). |
| `StreamEngineLateEventsDropped` | warning | Eventos chegaram após a purga da janela e foram descartados. | Aumentar `allowed_lateness`/`out_of_orderness` ou corrigir o relógio da fonte. Ver `stream_engine_late_dropped_total`. |
| `StreamEngineRestConnectionsRejected` | warning | O servidor responde 503 "servidor ocupado": `max_connections` (64 por padrão) saturado. | Procurar clientes que não fecham conexões. Aumentar réplicas ou o limite depois de medir a carga. |
| `StreamEngineRestSeriesDropped` | warning | Séries de métricas descartadas pelo limite de cardinalidade. | Procurar labels de alta cardinalidade (ids, chaves) nas métricas. |
| `StreamEngineCheckpointsStalled` | critical | Há registros de entrada, mas nenhum checkpoint concluído em 15 min. | Verificar espaço e permissões do diretório de estado, logs de checkpoint e backpressure do sink. |
| `StreamEngineSinkStalled` | critical | Há registros de entrada, mas nenhuma escrita no sink em 15 min. | Verificar o destino: permissões, disco cheio, endpoint indisponível. |

## Procedimentos

### Rotacionar o token da API
1. Atualizar o Secret `stream-engine-token` (chave `token`, mínimo de 16 caracteres).
2. Reiniciar os pods: `kubectl rollout restart deployment/stream-engine`. O token é lido da variável de
   ambiente na inicialização, então sem reinício o processo continua com o valor antigo.
3. Atualizar o arquivo de credenciais do Prometheus (`credentials_file`) e os clientes.

### Erros comuns
- **401**: falta o cabeçalho `Authorization: Bearer <token>`, ou o token está errado. `/health` nunca exige token.
- **404 em `/state/{key}`**: a chave não existe. A visão de estado só é atualizada quando uma janela é emitida.
- **400 em `/jobs/{id}`**: o id não é numérico. Em `/jobs`, `state` desconhecido ou `limit` inválido também resultam em 400.
- **503**: servidor ocupado (ver `StreamEngineRestConnectionsRejected`).

## Limites conhecidos
- Sem TLS no processo: o TLS é feito pelo proxy incluído (serviço `tls` no compose; Ingress com TLS no Helm) ou por gateway/service mesh.
- O pipeline lê arquivos (modo follow para crescimento contínuo) ou até N conexões TCP sequenciais por execução (`--listen --max-connections N`), cada uma como lote com janelas próprias. Kafka está disponível pelo subcomando `kafka-platform` (feature `kafka`). Para retomar após reinício, use o mesmo `--offsets`: a leitura continua do último offset confirmado.
- Jobs `ndjson` executam um por vez (worker sequencial). Cancelar um job em execução não o interrompe; ele termina e o cancelamento só vale para jobs ainda `queued`.
- Jobs sem `--data-dir` ficam em memória e são perdidos ao reiniciar. Com `--data-dir`, o estado é gravado em `jobs.json` e restaurado; jobs interrompidos viram `failed`.
- `serve` não expõe `/state/{key}`; use `platform`.
- Sem limite de tentativas de autenticação no processo: aplique rate limiting no gateway.
