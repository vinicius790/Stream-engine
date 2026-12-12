//! Demonstração do módulo `jobspec`: lê um job TOML, valida, exporta e executa.

use stream_engine::jobspec::{run, Dag, Limits, RunConfig};

const JOB: &str = r#"
name = "demo"

[[nodes]]
id = "a"
kind = "source"
source = "memory"
records = [
  { ts = 1, user = "ana", v = 3 },
  { ts = 7, user = "bob", v = 5 },
  { ts = 9, user = "ana", v = 4 },
  { ts = 16, user = "ana", v = 1 },
]

[[nodes]]
id = "b"
kind = "source"
source = "memory"
records = [ { ts = 3, user = "bob", v = 2 } ]

[[nodes]]
id = "todos"
kind = "union"
inputs = ["a", "b"]

[[nodes]]
id = "grandes"
kind = "filter"
inputs = ["todos"]
field = "v"
op = "ge"
value = 2

[[nodes]]
id = "por_usuario"
kind = "key_by"
inputs = ["grandes"]
field = "user"

[[nodes]]
id = "media"
kind = "window"
inputs = ["por_usuario"]
window = "sliding"
size = 10
slide = 5
agg = "avg"
field = "v"

[[nodes]]
id = "saida"
kind = "sink"
inputs = ["media"]
sink = "memory"
"#;

fn main() {
    let dag = match Dag::from_toml(JOB, &Limits::default()) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("job inválido: {e}");
            return;
        }
    };
    println!("== plano ==");
    for p in dag.plan() {
        println!("{:>2}. {} ({}) <- {:?}", p.position, p.id, p.kind, p.inputs);
    }
    println!("\n== DOT ==\n{}", dag.to_dot());
    println!("== Mermaid ==\n{}", dag.to_mermaid());
    match run(&dag, &RunConfig::default()) {
        Ok(out) => {
            println!("== saída ==");
            for (sink, recs) in &out.sinks {
                for r in recs {
                    println!("[{sink}] {r}");
                }
            }
            println!("estatísticas: {:?}", out.stats);
        }
        Err(e) => eprintln!("falha na execução: {e}"),
    }
}
