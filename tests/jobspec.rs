//! Testes de integração do módulo `jobspec`.

use serde_json::json;
use stream_engine::jobspec::{run, Dag, JobError, JobSpec, Limits, RunConfig};

const JOB: &str = r#"
name = "vendas"

[[nodes]]
id = "pedidos"
kind = "source"
source = "memory"
time_field = "ts"
records = [
  { ts = 1,  loja = "sp", valor = 10, status = "ok" },
  { ts = 4,  loja = "rj", valor = 20, status = "ok" },
  { ts = 6,  loja = "sp", valor = 99, status = "cancelado" },
  { ts = 8,  loja = "sp", valor = 30, status = "ok" },
  { ts = 12, loja = "rj", valor = 40, status = "ok" },
]

[[nodes]]
id = "validos"
kind = "filter"
inputs = ["pedidos"]
field = "status"
op = "eq"
value = "ok"

[[nodes]]
id = "por_loja"
kind = "key_by"
inputs = ["validos"]
field = "loja"

[[nodes]]
id = "total"
kind = "window"
inputs = ["por_loja"]
window = "tumbling"
size = 10
agg = "sum"
field = "valor"

[[nodes]]
id = "saida"
kind = "sink"
inputs = ["total"]
sink = "memory"
"#;

#[test]
fn job_completo_do_toml_ate_a_saida() {
    let dag = Dag::from_toml(JOB, &Limits::default()).unwrap();
    let ids: Vec<String> = dag.plan().into_iter().map(|p| p.id).collect();
    assert_eq!(ids, ["pedidos", "validos", "por_loja", "total", "saida"]);

    let out = run(&dag, &RunConfig::default()).unwrap();
    assert_eq!(
        out.sinks["saida"],
        vec![
            json!({"key":"rj","window_start":0,"window_end":10,"sum":20.0}),
            json!({"key":"sp","window_start":0,"window_end":10,"sum":40.0}),
            json!({"key":"rj","window_start":10,"window_end":20,"sum":40.0}),
        ]
    );
    assert_eq!(out.stats.records_in, 5);
    assert_eq!(out.stats.late_dropped, 0);
}

#[test]
fn exportacoes_sao_estaveis() {
    let dag = Dag::from_toml(JOB, &Limits::default()).unwrap();
    assert_eq!(dag.to_dot(), dag.to_dot());
    assert!(dag.to_dot().contains("\"por_loja\" -> \"total\";"));
    assert!(dag.to_mermaid().starts_with("flowchart LR"));
}

#[test]
fn erros_trazem_o_caminho_exato() {
    let ruim = JOB.replace("inputs = [\"pedidos\"]", "inputs = [\"fantasma\"]");
    match Dag::from_toml(&ruim, &Limits::default()) {
        Err(JobError::Invalid { path, message }) => {
            assert_eq!(path, "nodes[1].inputs[0]");
            assert!(message.contains("fantasma"));
        }
        outro => panic!("{outro:?}"),
    }
    let sem_chave = JOB.replace("inputs = [\"por_loja\"]", "inputs = [\"validos\"]");
    assert!(matches!(
        Dag::from_toml(&sem_chave, &Limits::default()),
        Err(JobError::Invalid { .. })
    ));
}

#[test]
fn spec_e_reutilizavel() {
    let spec = JobSpec::from_toml(JOB).unwrap();
    let a = Dag::build(&spec, &Limits::default()).unwrap();
    let b = Dag::build(&spec, &Limits::default()).unwrap();
    assert_eq!(a, b);
}

#[test]
fn tolerancia_a_desordem_evita_descarte() {
    let t = JOB.replace("{ ts = 8,", "{ ts = 2,");
    let dag = Dag::from_toml(&t, &Limits::default()).unwrap();
    let estrito = run(&dag, &RunConfig::default()).unwrap();
    assert_eq!(estrito.stats.late_dropped, 0);
    // ts=2 chega depois de ts=6, mas a janela [0,10) ainda está aberta.
    let tolerante = RunConfig {
        max_out_of_orderness: 5,
        ..RunConfig::default()
    };
    let r = run(&dag, &tolerante).unwrap();
    assert_eq!(r.sinks["saida"], estrito.sinks["saida"]);
}
