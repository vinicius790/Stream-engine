//! CLI do stream-engine (catálogo 2.3).
//!
//! Códigos de saída: `0` sucesso; `1` erro de execução/validação (inclui
//! `--restore-checkpoint` sem `--checkpoint-dir`); `2` erro de uso detectado pelo parser.

use anyhow::{bail, Context, Result};
use clap::Parser;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use stream_engine::config::{resolve_window_kind, FileConfig, SourceKindCfg, WindowKindCfg};
use stream_engine::operator::AggregateFn;
use stream_engine::pipeline::{Pipeline, PipelineConfig};
use stream_engine::sink::{FileSink, MemorySink, PrintFormat, PrintSink, Sink};
use stream_engine::source::{
    FileSource, InMemoryTopic, MalformedPolicy, MemorySource, SocketOptions, SocketSource,
    TopicMessage,
};
use stream_engine::types::WindowResult;
use stream_engine::OffsetStore;
use stream_engine::RunStats;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "stream-engine",
    version,
    about = "Mini-Flink — janelas tumbling/sliding/session + at-least-once (catálogo 2.3)",
    after_help = "Códigos de saída: 0 = ok, 1 = erro de execução/validação, 2 = uso inválido.\n\
                  Exemplo de restore: stream-engine run -i in.jsonl -o out.jsonl \
                  --checkpoint-dir chk --restore-checkpoint"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(clap::Subcommand, Debug)]
enum Cmd {
    /// Word-count demo (tópico in-memory + tumbling count).
    WordCount {
        #[arg(long, default_value_t = 1000)]
        window_ms: i64,
    },
    /// Telemetria demo (sum de damage por player).
    Telemetry {
        #[arg(long, default_value_t = 2000)]
        window_ms: i64,
    },
    /// Processa NDJSON (arquivo ou socket TCP) com janela tumbling, sliding ou session.
    ///
    /// Flags explícitas sobrepõem valores de `--config`.
    Run(Box<RunArgs>),
    /// Valida um arquivo de config (TOML/JSON) e checa se os caminhos existem.
    Validate {
        #[arg(long, short = 'c')]
        config: PathBuf,
    },
    /// Executa um NDJSON no runtime completo (PII, UDF, qualidade, auditoria, SLO) expondo o
    /// plano de controle autenticado: `/health`, `/metrics` (métricas do motor) e `/state/{key}`.
    Platform(Box<PlatformArgs>),
    /// Lê NDJSON de um tópico Kafka (requer `--features kafka`).
    #[cfg(feature = "kafka")]
    KafkaPlatform(Box<KafkaArgs>),
    /// Sobe a API REST de controle (`/health`, `/metrics`, `/jobs`).
    ///
    /// Padrão: somente loopback. Dentro de contêiner use `--bind 0.0.0.0:8080`.
    Serve {
        /// Endereço de bind (ex.: `0.0.0.0:8080`).
        #[arg(long, default_value = "127.0.0.1:8080")]
        bind: std::net::SocketAddr,
        /// Variável de ambiente com o token Bearer (mín. 16 caracteres). Nunca passe o token como argumento.
        #[arg(long, value_name = "VAR")]
        token_env: Option<String>,
        /// Permite escutar fora do loopback sem token (inseguro).
        #[arg(long)]
        allow_no_auth: bool,
        /// Diretório de dados: persiste jobs (`jobs.json`) e executa jobs `ndjson` sobre arquivos NDJSON nele.
        #[arg(long, value_name = "DIR")]
        data_dir: Option<PathBuf>,
    },
    /// Benchmark in-memory: N records sintéticos pelo pipeline (count), mede tempo real.
    Bench {
        #[arg(long, short = 'n', default_value_t = 100_000)]
        records: u64,
        #[arg(long, default_value_t = 16)]
        keys: u64,
        #[arg(long, default_value_t = 1000)]
        window_ms: i64,
        #[arg(long, default_value_t = 1)]
        partitions: u32,
    },
    /// Mostra offsets commitados.
    Offsets {
        #[arg(long, default_value = "data/offsets/offsets.json")]
        path: PathBuf,
    },
    /// Executa o pipeline Enterprise Lakehouse V4.0 (CDC + PII + DQ + Columnar + Iceberg + Audit).
    Lakehouse {
        #[arg(long, default_value_t = 1000)]
        window_ms: i64,
    },
    /// Executa uma consulta Streaming SQL sobre NDJSON real (`--input`) ou lote demonstrativo.
    Sql {
        #[arg(
            long,
            default_value = "SELECT region, amount FROM orders WHERE amount > 100 LIMIT 10"
        )]
        query: String,
        /// Arquivo NDJSON de entrada opcional (quando omitido, usa lote de demonstração).
        #[arg(long, short = 'i')]
        input: Option<PathBuf>,
        /// Arquivo NDJSON de saída opcional para gravar as linhas emitidas.
        #[arg(long, short = 'o')]
        output: Option<PathBuf>,
    },
    /// Simula o Plano de Controle Distribuído V4.0 (Raft + SWIM + JobManager + Autoscaler).
    ClusterSim {
        #[arg(long, default_value_t = 3)]
        workers: usize,
        #[arg(long, default_value_t = 4)]
        parallelism: usize,
        #[arg(long, default_value_t = 8)]
        splits: usize,
    },
    /// Executa o pipeline com janela deslizante Two-Stacks SABA O(1) amortizado.
    Saba { #[arg(long, short = 'n', default_value_t = 100_000)] records: usize, #[arg(long, default_value_t = 100)] window: usize, #[arg(long, default_value_t = 10)] slide: usize },
    LiveCluster { #[arg(long, default_value_t = 3)] workers: usize, #[arg(long, default_value_t = 6)] splits: usize, #[arg(long, default_value_t = true)] simulate_failover: bool },
    SqlStream { #[arg(long, default_value = "SELECT region, SUM(amount) AS total FROM orders WHERE amount >= 50 GROUP BY region, TUMBLE(ts, 1000)")] query: String },
    PlatformDemo { #[arg(long, default_value = "acme-corp")] tenant: String, #[arg(long, short = 'n', default_value_t = 20)] events: usize },
    FuzzParsers { #[arg(long, default_value_t = 0x5EED_2026)] seed: u64, #[arg(long, short = 'n', default_value_t = 200)] iterations: usize },
}

#[derive(clap::Args, Debug, Default)]
struct RunArgs {
    /// Config TOML (ou JSON se `.json`); flags explícitas têm precedência.
    #[arg(long, short = 'c')]
    config: Option<PathBuf>,
    #[arg(long, value_enum)]
    source: Option<SourceKind>,
    /// Arquivo de entrada (com --source file).
    #[arg(long, short = 'i')]
    input: Option<PathBuf>,
    /// host:port para conectar (com --source socket; lê até EOF).
    #[arg(long)]
    addr: Option<String>,
    /// Arquivo NDJSON de saída. Opcional se `--print` for usado.
    #[arg(long, short = 'o')]
    output: Option<PathBuf>,
    /// Imprime cada janela fechada no stdout.
    #[arg(long, value_enum, num_args = 0..=1, default_missing_value = "human")]
    print: Option<PrintKind>,
    /// [default: data/offsets/offsets.json]
    #[arg(long)]
    offsets: Option<PathBuf>,
    /// Tipo de janela [default: tumbling].
    #[arg(long, value_enum)]
    window: Option<WindowArg>,
    /// Tamanho da janela (tumbling/sliding) [default: 1000].
    #[arg(long)]
    window_ms: Option<i64>,
    /// Passo da janela sliding (obrigatório com --window sliding; <= window_ms).
    #[arg(long)]
    slide_ms: Option<i64>,
    /// Gap de inatividade da janela session (obrigatório com --window session).
    #[arg(long)]
    session_gap_ms: Option<i64>,
    /// [default: count]
    #[arg(long, value_enum)]
    agg: Option<Agg>,
    #[arg(long)]
    allowed_lateness: Option<i64>,
    #[arg(long)]
    out_of_orderness: Option<i64>,
    #[arg(long, default_value_t = false)]
    auto_watermark: bool,
    /// Diretório para snapshots chk-<id>.json (offsets + estado keyed da janela).
    #[arg(long)]
    checkpoint_dir: Option<PathBuf>,
    /// Checkpoint a cada N records (padrão 1000 quando há checkpoint_dir).
    #[arg(long)]
    checkpoint_every: Option<usize>,
    /// Lista os eventos descartados por atraso (side output).
    #[arg(long, default_value_t = false)]
    show_late: bool,
    /// Restaura o último chk-*.json de `--checkpoint-dir` (offsets + estado da janela).
    /// Exige `--checkpoint-dir` (ou `checkpoint_dir` no config); sem ele, sai com código 1.
    #[arg(long, default_value_t = false)]
    restore_checkpoint: bool,
    /// Socket: encerra o stream se o peer ficar ocioso por mais que N ms.
    #[arg(long)]
    read_timeout_ms: Option<u64>,
    /// Socket: timeout de conexão em ms [default: 10000].
    #[arg(long)]
    connect_timeout_ms: Option<u64>,
    /// Socket: linha malformada vira erro (padrão: ignora e conta).
    #[arg(long, default_value_t = false)]
    strict_lines: bool,
    /// Abre `--output` em modo append em vez de truncar.
    #[arg(long, default_value_t = false)]
    append: bool,
    /// Rotaciona `--output` automaticamente ao exceder N bytes (0 = desativado).
    #[arg(long)]
    max_output_bytes: Option<u64>,
    /// Executa um DAG declarativo `jobspec` (arquivo TOML) em vez do modo NDJSON padrão.
    #[arg(long)]
    spec: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum PrintKind {
    Human,
    Json,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
enum WindowArg {
    Tumbling,
    Sliding,
    Session,
}

impl From<WindowArg> for WindowKindCfg {
    fn from(w: WindowArg) -> Self {
        match w {
            WindowArg::Tumbling => WindowKindCfg::Tumbling,
            WindowArg::Sliding => WindowKindCfg::Sliding,
            WindowArg::Session => WindowKindCfg::Session,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
enum SourceKind {
    File,
    Socket,
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum Agg {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

impl From<Agg> for AggregateFn {
    fn from(a: Agg) -> Self {
        match a {
            Agg::Count => AggregateFn::Count,
            Agg::Sum => AggregateFn::Sum,
            Agg::Min => AggregateFn::Min,
            Agg::Max => AggregateFn::Max,
            Agg::Avg => AggregateFn::Avg,
        }
    }
}

/// Caminho canônico mesmo para arquivos ainda inexistentes (canoniza o diretório pai).
fn canonical(p: &Path) -> Option<PathBuf> {
    if let Ok(c) = p.canonicalize() {
        return Some(c);
    }
    let parent = p
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    Some(parent.canonicalize().ok()?.join(p.file_name()?))
}

/// `true` se `a` e `b` apontam para o mesmo arquivo (após canonizar).
fn same_file(a: &Path, b: &Path) -> bool {
    match (canonical(a), canonical(b)) {
        (Some(x), Some(y)) => x == y,
        _ => a == b,
    }
}

#[derive(clap::Args, Debug)]
struct PlatformArgs {
    /// Arquivo NDJSON de entrada.
    #[arg(long, short = 'i', conflicts_with = "listen")]
    input: Option<PathBuf>,
    /// Escuta uma conexão TCP e lê NDJSON dela até o cliente fechar (alternativa a --input).
    #[arg(long, conflicts_with = "input")]
    listen: Option<std::net::SocketAddr>,
    /// Quantas conexões aceitar sequencialmente em --listen. Cada conexão é um lote com janelas próprias.
    #[arg(long, default_value_t = 1)]
    max_connections: usize,
    /// Arquivo NDJSON de saída. Opcional se `--print` for usado.
    #[arg(long, short = 'o')]
    output: Option<PathBuf>,
    /// Imprime cada janela fechada no stdout.
    #[arg(long)]
    print: bool,
    /// Arquivo de offsets.
    #[arg(long, default_value = "data/offsets/offsets.json")]
    offsets: PathBuf,
    /// Tamanho da janela tumbling em ms.
    #[arg(long, default_value_t = 1000)]
    window_ms: i64,
    /// Agregação [default: sum].
    #[arg(long, value_enum)]
    agg: Option<Agg>,
    #[arg(long, default_value_t = 0)]
    allowed_lateness: i64,
    #[arg(long, default_value_t = 0)]
    out_of_orderness: i64,
    /// Mascara PII (e-mail, CPF, cartão) nas chaves antes de agregar.
    #[arg(long)]
    pii_masking: bool,
    /// Filtro UDF aplicado antes da agregação.
    #[arg(long)]
    udf_filter: Option<String>,
    /// Limite de registros por segundo (token bucket).
    #[arg(long)]
    rate_limit: Option<f64>,
    /// Endereço do plano de controle.
    #[arg(long, default_value = "127.0.0.1:9090")]
    control_addr: std::net::SocketAddr,
    /// Variável de ambiente com o token Bearer (mín. 16 caracteres).
    #[arg(long, value_name = "VAR")]
    token_env: String,
    /// Mantém o plano de controle no ar por N segundos após o fim do arquivo (scrape e `/state`).
    #[arg(long, default_value_t = 0)]
    linger_secs: u64,
    /// Modo follow: continua lendo quando o arquivo cresce (como `tail -F`). Não termina sozinho.
    #[arg(long)]
    follow: bool,
    /// Intervalo de verificação do modo follow, em ms.
    #[arg(long, default_value_t = 200)]
    poll_ms: u64,
}

/// Argumentos do `kafka-platform` (somente com a feature `kafka`).
#[cfg(feature = "kafka")]
#[derive(clap::Args, Debug)]
struct KafkaArgs {
    /// Brokers Kafka (host:porta, separados por vírgula).
    #[arg(long)]
    brokers: String,
    /// Tópico de entrada (valores NDJSON).
    #[arg(long)]
    topic: String,
    /// Grupo de consumidores.
    #[arg(long)]
    group: String,
    /// Arquivo NDJSON de saída das janelas.
    #[arg(long, short = 'o')]
    output: PathBuf,
    /// Arquivo de offsets (retomada do último offset gravado).
    #[arg(long, default_value = "data/offsets/offsets.json")]
    offsets: PathBuf,
    /// Tamanho da janela tumbling em ms.
    #[arg(long, default_value_t = 1000)]
    window_ms: i64,
    /// Agregação [default: sum].
    #[arg(long, value_enum)]
    agg: Option<Agg>,
    /// Tolerância a atrasos em ms.
    #[arg(long, default_value_t = 0)]
    allowed_lateness: i64,
    /// Endereço do plano de controle.
    #[arg(long, default_value = "127.0.0.1:9090")]
    control_addr: std::net::SocketAddr,
    /// Variável de ambiente com o token Bearer (mín. 16 caracteres).
    #[arg(long, value_name = "VAR")]
    token_env: String,
}

/// Executa o pipeline sobre um tópico Kafka, expondo o plano de controle autenticado.
#[cfg(feature = "kafka")]
fn kafka_cmd(a: KafkaArgs) -> Result<()> {
    use stream_engine::connector::kafka::KafkaJsonSource;
    use stream_engine::pipeline::{RuntimeConfig, StreamRuntime};

    let token = std::env::var(&a.token_env)
        .map_err(|_| anyhow::anyhow!("variável de ambiente {} ausente ou inválida", a.token_env))?;
    if token.len() < 16 {
        bail!("o token em {} deve ter ao menos 16 caracteres", a.token_env);
    }
    let store = OffsetStore::open(&a.offsets)
        .with_context(|| format!("abrir offsets {}", a.offsets.display()))?;
    let file = FileSink::create(&a.output)
        .with_context(|| format!("abrir output {}", a.output.display()))?;
    let mut sink = TeeSink {
        file: Some(file),
        print: None,
    };
    let config = RuntimeConfig {
        window_ms: a.window_ms,
        agg: a.agg.unwrap_or(Agg::Sum).into(),
        allowed_lateness_ms: a.allowed_lateness,
        ..RuntimeConfig::default()
    };
    let mut runtime = StreamRuntime::new(config, store);
    let control = runtime.start_control_plane(a.control_addr, token)?;
    println!("plano de controle em http://{}", control.local_addr());

    let source_offsets = runtime.offsets.clone();
    let mut source =
        KafkaJsonSource::<String, String>::connect(&a.brokers, a.topic.clone(), &a.group)?;
    let resumed = source.assign_from_offset_store(&source_offsets)?;
    println!("kafka: {} partição(ões) atribuída(s) em {}", resumed, a.topic);
    let report = runtime.execute(&mut source, &mut sink)?;
    println!(
        "ok: records_in={} windows={}",
        report.records_in, report.windows_emitted
    );
    control.shutdown();
    Ok(())
}

/// Executa o runtime completo sobre um NDJSON, expondo o plano de controle autenticado.
fn platform_cmd(a: PlatformArgs) -> Result<()> {
    use stream_engine::pipeline::{RuntimeConfig, StreamRuntime};

    let token = std::env::var(&a.token_env).map_err(|_| {
        anyhow::anyhow!("variável de ambiente {} ausente ou inválida", a.token_env)
    })?;
    if token.len() < 16 {
        bail!("o token em {} deve ter ao menos 16 caracteres", a.token_env);
    }
    if a.output.is_none() && !a.print {
        bail!("informe --output e/ou --print");
    }
    if let Some(o) = &a.output {
        if a.input.as_ref().is_some_and(|i| same_file(o, i)) {
            bail!(
                "--output ({}) não pode ser o mesmo arquivo do --input",
                o.display()
            );
        }
        if same_file(o, &a.offsets) {
            bail!(
                "--output ({}) não pode ser o mesmo arquivo de --offsets",
                o.display()
            );
        }
    }

    let store = OffsetStore::open(&a.offsets)
        .with_context(|| format!("abrir offsets {}", a.offsets.display()))?;
    let file = match &a.output {
        Some(o) => Some(
            FileSink::create(o).with_context(|| format!("abrir output {}", o.display()))?,
        ),
        None => None,
    };
    let print = a
        .print
        .then(|| PrintSink::new("print", std::io::stdout(), PrintFormat::Human));
    let mut sink = TeeSink { file, print };

    let config = RuntimeConfig {
        window_ms: a.window_ms,
        agg: a.agg.unwrap_or(Agg::Sum).into(),
        allowed_lateness_ms: a.allowed_lateness,
        out_of_orderness_ms: a.out_of_orderness,
        pii_masking: a.pii_masking,
        udf_filter: a.udf_filter,
        rate_limit_per_sec: a.rate_limit,
        ..RuntimeConfig::default()
    };
    let mut runtime = StreamRuntime::new(config, store);
    let control = runtime.start_control_plane(a.control_addr, token)?;
    println!("plano de controle em http://{}", control.local_addr());

    let source_offsets = runtime.offsets.clone();
    let report = match (&a.input, a.listen) {
        (Some(input), None) => {
            let mut source = FileSource::open(input, &source_offsets)
                .with_context(|| format!("abrir input {}", input.display()))?;
            if a.follow {
                println!("modo follow: aguardando novas linhas em {}", input.display());
                source = source.with_follow(Duration::from_millis(a.poll_ms));
            }
            runtime.execute(&mut source, &mut sink)?
        }
        (None, Some(addr)) => {
            if a.follow {
                bail!("--follow só se aplica a --input");
            }
            if a.max_connections == 0 {
                bail!("--max-connections deve ser >= 1");
            }
            let listener = std::net::TcpListener::bind(addr)
                .with_context(|| format!("escutar em {addr}"))?;
            println!("aguardando até {} conexão(ões) NDJSON em {addr}", a.max_connections);
            let mut last = None;
            for n in 1..=a.max_connections {
                let mut source = stream_engine::source::SocketSource::accept_from(&listener, &source_offsets)
                    .with_context(|| format!("aceitar conexão {n} em {addr}"))?;
                let report = runtime.execute(&mut source, &mut sink)?;
                println!("conexão {n}: records_in={} windows={}", report.records_in, report.windows_emitted);
                last = Some(report);
            }
            last.ok_or_else(|| anyhow::anyhow!("nenhuma conexão processada"))?
        }
        _ => bail!("informe exatamente um de --input ou --listen"),
    };
    println!(
        "ok: records_in={} windows={} pii_redacted={} udf_filtered={} throttled={} audit_chain_valid={} slo_healthy={}",
        report.records_in,
        report.windows_emitted,
        report.records_pii_redacted,
        report.records_udf_filtered,
        report.records_rate_throttled,
        report.audit_chain_valid,
        report.slo_healthy
    );
    if a.linger_secs > 0 {
        println!("mantendo o plano de controle por {}s", a.linger_secs);
        std::thread::sleep(Duration::from_secs(a.linger_secs));
    }
    control.shutdown();
    Ok(())
}

/// Sobe a API REST de controle até o processo ser encerrado.
fn serve_cmd(
    bind: std::net::SocketAddr,
    token_env: Option<String>,
    allow_no_auth: bool,
    data_dir: Option<PathBuf>,
) -> Result<()> {
    use std::sync::Arc;
    use stream_engine::rest::{
        build_router, AuthToken, HttpMetrics, InMemoryJobRegistry, JobRegistry, Server,
        ServerConfig,
    };

    let auth_token = match token_env {
        Some(var) => {
            let value = std::env::var(&var)
                .map_err(|_| anyhow::anyhow!("variável de ambiente {var} ausente ou inválida"))?;
            Some(AuthToken::new(value)?)
        }
        None => None,
    };
    if auth_token.is_none() && !bind.ip().is_loopback() && !allow_no_auth {
        anyhow::bail!(
            "escutar em {bind} sem token é inseguro: use --token-env <VAR> ou --allow-no-auth"
        );
    }

    let metrics = Arc::new(HttpMetrics::default());
    let registry: Arc<dyn JobRegistry> = match &data_dir {
        None => Arc::new(InMemoryJobRegistry::default()) as Arc<dyn JobRegistry>,
        Some(dir) => {
            std::fs::create_dir_all(dir)
                .with_context(|| format!("criar diretório de dados {}", dir.display()))?;
            let inner = Arc::new(InMemoryJobRegistry::default());
            let restored = stream_engine::rest::runner::restore_jobs(&inner, dir.as_path())
                .with_context(|| format!("restaurar jobs de {}", dir.display()))?;
            println!("jobs restaurados de {}: {restored}", dir.display());
            let persistent =
                stream_engine::rest::runner::PersistentJobRegistry::open(inner, dir.clone())?;
            Arc::new(persistent) as Arc<dyn JobRegistry>
        }
    };
    let router = build_router(registry, metrics.clone())?;
    let config = ServerConfig {
        bind_addr: bind,
        auth_token,
        ..ServerConfig::default()
    };
    let server = Server::bind(config, router, metrics)?;
    println!("stream-engine REST em http://{}", server.local_addr()?);
    server.serve()?;
    Ok(())
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    match Cli::parse().cmd {
        Cmd::WordCount { window_ms } => demo_word_count(window_ms),
        Cmd::Telemetry { window_ms } => demo_telemetry(window_ms),
        Cmd::Run(args) => run_cmd(*args),
        Cmd::Platform(args) => platform_cmd(*args),
        #[cfg(feature = "kafka")]
        Cmd::KafkaPlatform(args) => kafka_cmd(*args),
        Cmd::Serve {
            bind,
            token_env,
            allow_no_auth,
            data_dir,
        } => serve_cmd(bind, token_env, allow_no_auth, data_dir),
        Cmd::Validate { config } => validate_cmd(config),
        Cmd::Bench {
            records,
            keys,
            window_ms,
            partitions,
        } => bench_cmd(records, keys, window_ms, partitions),
        Cmd::Offsets { path } => show_offsets(path),
        Cmd::Lakehouse { window_ms } => lakehouse_cmd(window_ms),
        Cmd::Sql { query, input, output } => sql_cmd(&query, input.as_deref(), output.as_deref()),
        Cmd::ClusterSim {
            workers,
            parallelism,
            splits,
        } => cluster_sim_cmd(workers, parallelism, splits),
        Cmd::Saba { records, window, slide } => saba_cmd(records, window, slide),
        Cmd::LiveCluster { workers, splits, simulate_failover } => live_cluster_cmd(workers, splits, simulate_failover),
        Cmd::SqlStream { query } => sql_stream_cmd(&query),
        Cmd::PlatformDemo { tenant, events } => platform_demo_cmd(&tenant, events),
        Cmd::FuzzParsers { seed, iterations } => fuzz_parsers_cmd(seed, iterations),
    }
}

fn demo_word_count(window_ms: i64) -> Result<()> {
    let offsets = OffsetStore::in_memory();
    let topic = InMemoryTopic::new("demo-words", 2);
    topic.publish_batch(
        [
            ("hello", "hello", 100),
            ("world", "world", 200),
            ("hello", "hello", 300),
            ("hello", "hello", 1100),
            ("world", "world", 1200),
            ("flink", "flink", 1300),
        ]
        .into_iter()
        .map(|(k, v, t)| TopicMessage::new(k, v, t)),
    )?;
    let mut source = MemorySource::new(topic, &offsets).with_watermarks(2, 0);
    let config = PipelineConfig {
        window_ms,
        agg: AggregateFn::Count,
        checkpoint_every: Some(3),
        ..Default::default()
    };
    let mut pipeline = Pipeline::new(config, offsets);
    let mut sink = MemorySink::new();
    let results = pipeline.execute(&mut source, |v| v, |_| true, |_, v| v.clone(), &mut sink)?;
    println!("=== word-count (window_ms={window_ms}) ===");
    for r in &results {
        println!(
            "  key={:<8} window=[{}, {}) count={}",
            r.key, r.window_start, r.window_end, r.aggregate
        );
    }
    print_stats(&pipeline.stats);
    println!("committed: {:?}", pipeline.offsets.snapshot());
    if let Some(cp) = pipeline.checkpoints.last() {
        println!(
            "checkpoint stub id={} — {}",
            cp.barrier.checkpoint_id, cp.note
        );
    }
    Ok(())
}

fn demo_telemetry(window_ms: i64) -> Result<()> {
    let offsets = OffsetStore::in_memory();
    let topic = InMemoryTopic::new("telemetry", 1);
    topic.publish_batch(
        [
            ("p1", "10", 0),
            ("p1", "5", 500),
            ("p2", "20", 800),
            ("p1", "7", 2100),
            ("p2", "3", 2200),
        ]
        .into_iter()
        .map(|(k, v, t)| TopicMessage::new(k, v, t)),
    )?;
    let mut source = MemorySource::new(topic, &offsets).with_watermarks(1, 0);
    let config = PipelineConfig {
        window_ms,
        agg: AggregateFn::Sum,
        ..Default::default()
    };
    let mut pipeline = Pipeline::new(config, offsets);
    let mut sink = MemorySink::new();
    // Valores não numéricos são contados e descartados explicitamente (não viram 0).
    let invalid = std::cell::Cell::new(0u64);
    let results = pipeline.execute(
        &mut source,
        |v| v,
        |r| match r.value.trim().parse::<i64>() {
            Ok(dmg) => dmg > 0,
            Err(_) => {
                invalid.set(invalid.get().saturating_add(1));
                false
            }
        },
        |k, _| k.clone(),
        &mut sink,
    )?;
    println!("=== telemetry damage sum (window_ms={window_ms}) ===");
    if invalid.get() > 0 {
        println!(
            "  {} registro(s) com dano não numérico ignorado(s)",
            invalid.get()
        );
    }
    for r in &results {
        println!(
            "  player={:<4} window=[{}, {}) damage_sum={}",
            r.key, r.window_start, r.window_end, r.aggregate
        );
    }
    print_stats(&pipeline.stats);
    Ok(())
}

fn print_stats(s: &RunStats) {
    println!(
        "stats: records_in={} filtered={} windows_closed={} late_dropped={} checkpoints={}",
        s.records_in, s.records_filtered, s.windows_closed, s.late_dropped, s.checkpoints
    );
    println!(
        "       expanded={} late_accepted={} offset_commits={}",
        s.records_expanded, s.late_accepted, s.offset_commits
    );
}

/// Sink composto: arquivo NDJSON e/ou stdout.
struct TeeSink {
    file: Option<FileSink>,
    print: Option<PrintSink<std::io::Stdout>>,
}

impl Sink<String, i64> for TeeSink {
    fn invoke(&mut self, r: &WindowResult<String, i64>) -> stream_engine::error::Result<()> {
        if let Some(f) = self.file.as_mut() {
            f.invoke(r)?;
        }
        if let Some(p) = self.print.as_mut() {
            p.invoke(r)?;
        }
        Ok(())
    }
    fn flush(&mut self) -> stream_engine::error::Result<()> {
        if let Some(f) = self.file.as_mut() {
            <FileSink as Sink<String, i64>>::flush(f)?;
        }
        if let Some(p) = self.print.as_mut() {
            <PrintSink<_> as Sink<String, i64>>::flush(p)?;
        }
        Ok(())
    }
    fn name(&self) -> &str {
        "tee"
    }
}

fn run_cmd(a: RunArgs) -> Result<()> {
    if let Some(spec_path) = &a.spec {
        let (out, _mermaid) = stream_engine::pipeline::run_jobspec_file(spec_path)
            .with_context(|| format!("executar jobspec {}", spec_path.display()))?;
        println!(
            "ok: jobspec={} records_in={} emitted={}",
            spec_path.display(),
            out.stats.records_in,
            out.stats.records_out
        );
        return Ok(());
    }

    let fc = match &a.config {
        Some(p) => {
            FileConfig::load(p).with_context(|| format!("carregar config {}", p.display()))?
        }
        None => FileConfig::default(),
    };
    let src_cfg = fc.source.clone().unwrap_or_default();
    let kind = a.source.unwrap_or(match src_cfg.kind {
        SourceKindCfg::File => SourceKind::File,
        SourceKindCfg::Socket => SourceKind::Socket,
    });
    let input = a.input.or(src_cfg.path);
    let addr = a.addr.or(src_cfg.addr);
    let output = a.output.or(fc.output.clone());
    let offsets = a
        .offsets
        .or(fc.offsets.clone())
        .unwrap_or_else(|| PathBuf::from("data/offsets/offsets.json"));
    let checkpoint_dir = a.checkpoint_dir.or(fc.checkpoint_dir.clone());

    if a.restore_checkpoint && checkpoint_dir.is_none() {
        bail!("--restore-checkpoint exige --checkpoint-dir (ou checkpoint_dir no config)");
    }
    if let (Some(o), Some(i)) = (&output, &input) {
        if kind == SourceKind::File && same_file(o, i) {
            bail!(
                "--output ({}) não pode ser o mesmo arquivo do --input",
                o.display()
            );
        }
    }
    if let Some(o) = &output {
        if same_file(o, &offsets) {
            bail!(
                "--output ({}) não pode ser o mesmo arquivo de --offsets",
                o.display()
            );
        }
    }

    let mut config = fc.to_pipeline_config();
    if let Some(w) = a.window_ms {
        config.window_ms = w;
    }
    if let Some(g) = a.agg {
        config.agg = g.into();
    }
    if let Some(v) = a.allowed_lateness {
        config.allowed_lateness_ms = v;
    }
    if let Some(v) = a.out_of_orderness {
        config.out_of_orderness_ms = v;
    }
    config.auto_watermark |= a.auto_watermark;
    if a.checkpoint_every.is_some() {
        config.checkpoint_every = a.checkpoint_every;
    } else if config.checkpoint_every.is_none() && checkpoint_dir.is_some() {
        config.checkpoint_every = Some(1000);
    }
    config.checkpoint_every = config.checkpoint_every.filter(|n| *n > 0);

    // Janela: flags explícitas sobrepõem o config; parâmetros também.
    let window_kind = a.window.map(Into::into).or(fc.window).unwrap_or_default();
    config.window = resolve_window_kind(
        window_kind,
        config.window_ms,
        a.slide_ms.or(fc.slide_ms),
        a.session_gap_ms.or(fc.session_gap_ms),
    )
    .map_err(|e| anyhow::anyhow!("{e}"))?;
    Pipeline::validate_config(&config).map_err(|e| anyhow::anyhow!("{e}"))?;
    if output.is_none() && a.print.is_none() {
        bail!("informe --output e/ou --print (ou `output` no config)");
    }

    let store = OffsetStore::open(&offsets)
        .with_context(|| format!("abrir offsets {}", offsets.display()))?;
    let file = match &output {
        Some(o) => {
            let sink = if let Some(limit) = a.max_output_bytes {
                FileSink::with_max_bytes(o, limit, a.append)
            } else if a.append {
                FileSink::append(o)
            } else {
                FileSink::create(o)
            }
            .with_context(|| format!("abrir output {}", o.display()))?;
            Some(sink)
        }
        None => None,
    };
    let print = a.print.map(|k| {
        let fmt = match k {
            PrintKind::Human => PrintFormat::Human,
            PrintKind::Json => PrintFormat::JsonLines,
        };
        PrintSink::new("print", std::io::stdout(), fmt)
    });
    let mut sink = TeeSink { file, print };

    let show_late = a.show_late;
    let restore_checkpoint = a.restore_checkpoint;
    let build = |store| -> anyhow::Result<_> {
        let mut p = Pipeline::new(config.clone(), store);
        if show_late {
            p = p.with_late_side_output();
        }
        if let Some(d) = &checkpoint_dir {
            p = p.with_checkpoint_dir(d.clone());
            if restore_checkpoint {
                if let Some(id) = p.restore_from_checkpoint_dir(d)? {
                    println!("restored checkpoint id={id} from {}", d.display());
                } else {
                    println!("restore: nenhum snapshot em {}", d.display());
                }
            }
        }
        Ok(p)
    };
    let started = Instant::now();
    let (pipeline, results) = match kind {
        SourceKind::File => {
            let input = input
                .context("--input (ou source.path no config) é obrigatório com source file")?;
            let mut pipeline = build(store)?;
            let source_offsets = pipeline.offsets.clone();
            let mut source = FileSource::open(&input, &source_offsets)
                .with_context(|| format!("abrir input {}", input.display()))?;
            let results =
                pipeline.execute(&mut source, |v| v, |_| true, |k, _v| k.clone(), &mut sink)?;
            (pipeline, results)
        }
        SourceKind::Socket => {
            let addr =
                addr.context("--addr (ou source.addr no config) é obrigatório com source socket")?;
            let defaults = SocketOptions::default();
            let opts = SocketOptions {
                connect_timeout: a
                    .connect_timeout_ms
                    .map(Duration::from_millis)
                    .or(defaults.connect_timeout),
                read_timeout: a.read_timeout_ms.map(Duration::from_millis),
                malformed: if a.strict_lines {
                    MalformedPolicy::Strict
                } else {
                    MalformedPolicy::Skip
                },
                ..defaults
            };
            let mut pipeline = build(store)?;
            let source_offsets = pipeline.offsets.clone();
            let mut source = SocketSource::connect_with(addr.as_str(), &source_offsets, opts)
                .with_context(|| format!("conectar socket {addr}"))?;
            let results =
                pipeline.execute(&mut source, |v| v, |_| true, |k, _v| k.clone(), &mut sink)?;
            println!(
                "socket: {} linha(s) vazia(s)/comentário e {} malformada(s) ignorada(s)",
                source.skipped(),
                source.malformed()
            );
            (pipeline, results)
        }
    };
    let elapsed = started.elapsed();
    let snap: std::collections::BTreeMap<_, _> = pipeline.offsets.snapshot().into_iter().collect();
    println!("ok: windows={} committed={:?}", results.len(), snap);
    println!(
        "window: {} window_ms={}",
        pipeline.config.window, pipeline.config.window_ms
    );
    if pipeline.stats.late_firings > 0 {
        println!(
            "late firings (update-on-late): {}",
            pipeline.stats.late_firings
        );
    }
    print_stats(&pipeline.stats);
    println!("elapsed: {:.3} ms", elapsed.as_secs_f64() * 1e3);
    if let Some(late) = &pipeline.late_events {
        println!("late side output: {} evento(s)", late.len());
        for e in late {
            println!(
                "  late offset={} event_time={} watermark={:?}",
                e.offset, e.event_time, e.watermark
            );
        }
    }
    Ok(())
}

fn validate_cmd(path: PathBuf) -> Result<()> {
    let fc =
        FileConfig::load(&path).with_context(|| format!("config inválida {}", path.display()))?;
    let mut problems = Vec::new();
    if let Some(src) = &fc.source {
        if src.kind == SourceKindCfg::File {
            if let Some(p) = &src.path {
                if !p.is_file() {
                    problems.push(format!("source.path não existe: {}", p.display()));
                }
            }
        }
    }
    let parent_ok = |p: &PathBuf| {
        p.parent()
            .is_none_or(|d| d.as_os_str().is_empty() || d.is_dir())
    };
    if let Some(o) = &fc.output {
        if !parent_ok(o) {
            problems.push(format!("diretório de output não existe: {}", o.display()));
        }
    }
    if let Some(d) = &fc.checkpoint_dir {
        if d.exists() && !d.is_dir() {
            problems.push(format!("checkpoint_dir não é diretório: {}", d.display()));
        }
    }
    let pc = fc.to_pipeline_config();
    println!(
        "config {}: window={} window_ms={} agg={:?} allowed_lateness_ms={} out_of_orderness_ms={} auto_watermark={} checkpoint_every={:?}",
        path.display(),
        pc.window,
        pc.window_ms,
        pc.agg,
        pc.allowed_lateness_ms,
        pc.out_of_orderness_ms,
        pc.auto_watermark,
        pc.checkpoint_every
    );
    if problems.is_empty() {
        println!("valid: ok");
        Ok(())
    } else {
        for p in &problems {
            eprintln!("error: {p}");
        }
        bail!("{} problema(s) na config", problems.len())
    }
}

fn bench_cmd(n: u64, keys: u64, window_ms: i64, partitions: u32) -> Result<()> {
    if n == 0 || keys == 0 || partitions == 0 || window_ms <= 0 {
        bail!("records, keys, partitions e window_ms devem ser > 0");
    }
    let offsets = OffsetStore::in_memory();
    let topic = InMemoryTopic::new("bench", partitions);
    // Event time avança 1 ms por record → ~n/window_ms janelas por chave.
    topic.publish_batch((0..n).map(|i| {
        let k = format!("k{}", i % keys);
        TopicMessage::new(k.clone(), k, i as i64)
    }))?;
    let mut source = MemorySource::new(topic, &offsets).with_watermarks(1000, 0);
    let config = PipelineConfig {
        window_ms,
        agg: AggregateFn::Count,
        ..Default::default()
    };
    let mut pipeline = Pipeline::new(config, offsets);
    let mut sink = MemorySink::new();
    let started = Instant::now();
    let results = pipeline.execute(&mut source, |v| v, |_| true, |k, _| k.clone(), &mut sink)?;
    let secs = started.elapsed().as_secs_f64();
    let total: i64 = results.iter().map(|r| r.aggregate).sum();
    if u64::try_from(total).ok() != Some(pipeline.stats.records_in) {
        bail!(
            "bench inconsistente: soma das janelas {total} != records_in {}",
            pipeline.stats.records_in
        );
    }
    println!(
        "bench: records={} keys={} partitions={} window_ms={} windows={}",
        n,
        keys,
        partitions,
        window_ms,
        results.len()
    );
    println!(
        "bench: duration={:.3} ms throughput={:.0} records/s (in-memory, single thread, build {})",
        secs * 1e3,
        pipeline.stats.records_in as f64 / secs.max(f64::EPSILON),
        if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        }
    );
    print_stats(&pipeline.stats);
    Ok(())
}

fn show_offsets(path: PathBuf) -> Result<()> {
    let store = OffsetStore::open(&path)?;
    let snap = store.snapshot();
    if snap.is_empty() {
        println!("(nenhum offset commitado em {})", path.display());
    } else {
        let mut keys: Vec<_> = snap.keys().copied().collect();
        keys.sort();
        for p in keys {
            let o = snap[&p];
            println!("partition={p} committed={o} next={}", o.saturating_add(1));
        }
    }
    Ok(())
}

fn lakehouse_cmd(window_ms: i64) -> Result<()> {
    let msgs = vec![
        TopicMessage::new("BR", "120", 100),
        TopicMessage::new("US", "250", 200),
        TopicMessage::new("BR", "180", 300),
        TopicMessage::new("EU", "95000", 1100),
        TopicMessage::new("BR", "140", 1200),
    ];
    let rep = stream_engine::pipeline::run_enterprise_lakehouse_pipeline(msgs, window_ms)?;
    println!("=== enterprise-lakehouse-v4 (window_ms={window_ms}) ===");
    println!(
        "  ingested={} passed_dq={} quarantined={} anomalies={} vec_rows={} snapshot_id={} audit_ok={}",
        rep.records_ingested,
        rep.records_passed_dq,
        rep.records_quarantined,
        rep.anomalies_detected,
        rep.vectorized_batch_rows,
        rep.iceberg_snapshot_id,
        rep.audit_chain_valid
    );
    Ok(())
}

fn sql_cmd(query: &str, input: Option<&Path>, output: Option<&Path>) -> Result<()> {
    let rep = if let Some(in_path) = input {
        let reader = std::io::BufReader::new(
            std::fs::File::open(in_path)
                .with_context(|| format!("abrir entrada SQL {}", in_path.display()))?,
        );
        if let Some(out_path) = output {
            let mut writer = std::io::BufWriter::new(
                std::fs::File::create(out_path)
                    .with_context(|| format!("criar saída SQL {}", out_path.display()))?,
            );
            stream_engine::pipeline::execute_sql_over_ndjson(query, reader, Some(&mut writer))
                .map_err(|e| anyhow::anyhow!("{e}"))?
        } else {
            stream_engine::pipeline::execute_sql_over_ndjson::<_, std::io::Sink>(
                query, reader, None,
            )
            .map_err(|e| anyhow::anyhow!("{e}"))?
        }
    } else {
        use stream_engine::sql::expr::{Datum, Row};
        let mut rows = Vec::new();
        for (region, amount) in [("BR", 150i64), ("US", 80), ("EU", 420), ("BR", 310)] {
            let mut r = Row::new();
            r.insert("region".into(), Datum::Utf8(region.into()));
            r.insert("amount".into(), Datum::Int64(amount));
            rows.push(r);
        }
        stream_engine::pipeline::execute_streaming_sql_query(
            query,
            vec!["region".into(), "amount".into()],
            &rows,
        )
        .map_err(|e| anyhow::anyhow!("{e}"))?
    };
    println!("=== streaming-sql ===");
    println!(
        "  scanned={} emitted={} cost={:.2}",
        rep.rows_scanned, rep.rows_emitted, rep.estimated_cpu_cost
    );
    Ok(())
}

fn cluster_sim_cmd(workers: usize, parallelism: usize, splits: usize) -> Result<()> {
    let rep =
        stream_engine::pipeline::run_distributed_cluster_simulation(workers, parallelism, splits)
            .map_err(|e| anyhow::anyhow!("{e}"))?;
    println!("=== cluster-sim-v4 ===");
    println!(
        "  raft_leader={} term={} committed={} workers={} subtasks={} splits_assigned={} target_parallelism={}",
        rep.raft_leader_id,
        rep.raft_term,
        rep.raft_committed_entries,
        rep.active_workers,
        rep.scheduled_subtasks,
        rep.assigned_splits,
        rep.recommended_parallelism
    );
    Ok(())
}

fn saba_cmd(records: usize, window: usize, slide: usize) -> Result<()> {
    let mut offsets = OffsetStore::in_memory();
    let items: Vec<stream_engine::Record<String, i64>> = (0..records)
        .map(|i| {
            stream_engine::Record::new(
                format!("key-{}", i % 8),
                1i64,
                i as i64,
                stream_engine::Offset::new(0, i as u64),
            )
        })
        .collect();
    let mut source = stream_engine::source::MemorySource::from_records(items)?;
    let mut sink = stream_engine::sink::MemorySink::new();

    let start = Instant::now();
    let results = Pipeline::run_saba_sliding(
        window,
        slide,
        &mut offsets,
        &mut source,
        |v| {
            v.parse::<i64>()
                .expect("valor do benchmark deve ser numérico")
        },
        |_| true,
        |k, _| k.clone(),
        &mut sink,
    )?;
    let elapsed = start.elapsed();
    let rps = (records as f64) / elapsed.as_secs_f64().max(0.000_001);
    println!("=== saba-sliding-window-o1 ===");
    println!(
        "  records={} window_size={} slide_size={} windows_emitted={} elapsed={:.3?} throughput={:.0} rec/s",
        records, window, slide, results.len(), elapsed, rps
    );
    Ok(())
}

fn live_cluster_cmd(workers: usize, splits: usize, simulate_failover: bool) -> Result<()> {
    let mut cl = stream_engine::LiveCluster::start(workers)?;
    if simulate_failover && workers > 1 { cl.kill_worker(0); }
    let recs: Vec<_> = (0..60).map(|i| stream_engine::Record::new(format!("sku-{}", i % 10), 10, (i % 3) * 100, stream_engine::Offset::new(0, i as u64))).collect();
    let rep = cl.execute_job(recs, 1000, 5000, splits)?;
    println!("live-cluster healthy={}/{} failed_over={} frames={} windows={}", rep.workers_healthy, rep.workers_started, rep.splits_failed_over, rep.wire_frames_exchanged, rep.results.len());
    cl.shutdown(); Ok(())
}
fn sql_stream_cmd(query: &str) -> Result<()> {
    use stream_engine::sql::expr::{Datum, Row};
    let mut eng = stream_engine::ContinuousSqlEngine::compile(query)?;
    let rows: Vec<Row> = [("BR", 100i64, 100i64), ("BR", 80, 400), ("US", 250, 1200)].into_iter().map(|(r, a, t)| { let mut row = Row::new(); row.insert("region".into(), Datum::Utf8(r.into())); row.insert("amount".into(), Datum::Int64(a)); row.insert("ts".into(), Datum::Int64(t)); row }).collect();
    println!("{}", eng.explain_analyze(&rows)?.plan_text);
    Ok(())
}
fn platform_demo_cmd(tenant: &str, events: usize) -> Result<()> {
    use stream_engine::security::quota_governor::TenantPriorityClass;
    let tmp = tempfile::tempdir()?;
    let mut platform = stream_engine::StreamPlatform::open(tmp.path().join("state"), tmp.path().join("checkpoints"), "s3://lakehouse/orders", [7u8; 32])?;
    platform.onboard_tenant(tenant, "alice", 10_000, TenantPriorityClass::MissionCritical);
    for i in 0..events {
        let rec = stream_engine::Record::new(format!("sku-{}", i % 4), format!("order-{i}"), (i as i64) * 100, stream_engine::Offset::new(0, i as u64));
        let _ = platform.process_governed_event(tenant, "alice", (i + 1) as u64, rec, 25, &[1.0, (i % 5) as f64, 0.5, 2.0], &[0.1, 0.9, 0.2, 0.4])?;
    }
    let _ = platform.create_incremental_savepoint((events as i64) * 100)?;
    let rep = platform.health_report((events as u64) * 100)?;
    println!("platform tenant={tenant} accepted={} audit_valid={} merkle={} lsm_keys={} savepoints={} gate={:?}", rep.accepted_records, rep.audit_chain_valid, rep.audit_merkle_root, rep.lsm_live_keys, rep.savepoints_stored, rep.release_gate);
    Ok(())
}
fn fuzz_parsers_cmd(seed: u64, iterations: usize) -> Result<()> {
    let rep = stream_engine::ParserFuzzSuite::run_campaign(seed, iterations);
    println!("fuzz-parsers ok: seed={seed:#x} iter={iterations} udf={}/{} rest={}/{} jobspec={}/{} sef={}/{} sql={}/{}",
        rep.udf_compiled_ok, rep.udf_rejected_cleanly, rep.rest_parsed_ok, rep.rest_rejected_cleanly,
        rep.jobspec_parsed_ok, rep.jobspec_rejected_cleanly, rep.sef_parsed_ok, rep.sef_rejected_cleanly,
        rep.sql_parsed_ok, rep.sql_rejected_cleanly);
    Ok(())
}
