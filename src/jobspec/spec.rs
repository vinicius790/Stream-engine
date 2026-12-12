//! Estruturas desserializáveis (serde) do arquivo TOML de um job.

use serde_json::Value;

use super::error::{JobError, Result};

/// Tamanho máximo aceito para o texto TOML (1 MiB).
pub const MAX_SPEC_BYTES: usize = 1 << 20;

/// Tipo de um nó.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeKind {
    /// Origem de registros.
    Source,
    /// Projeção de campos.
    Map,
    /// Filtro por predicado.
    Filter,
    /// Atribui uma chave ao registro.
    KeyBy,
    /// Agregação em janela de tempo de evento.
    Window,
    /// Junção de vários fluxos.
    Union,
    /// Destino final.
    Sink,
}

impl NodeKind {
    /// Nome textual (o mesmo usado no TOML).
    pub fn as_str(self) -> &'static str {
        match self {
            NodeKind::Source => "source",
            NodeKind::Map => "map",
            NodeKind::Filter => "filter",
            NodeKind::KeyBy => "key_by",
            NodeKind::Window => "window",
            NodeKind::Union => "union",
            NodeKind::Sink => "sink",
        }
    }
}

/// Origem de uma fonte.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceKind {
    /// Registros embutidos em `records`.
    Memory,
    /// Arquivo JSON Lines em `path`.
    File,
}

/// Destino de um sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SinkKind {
    /// Coleta na saída da execução.
    Memory,
    /// Também grava JSON Lines em `path`.
    File,
}

/// Operador de comparação de um filtro.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CmpOp {
    /// Igual.
    Eq,
    /// Diferente.
    Ne,
    /// Menor.
    Lt,
    /// Menor ou igual.
    Le,
    /// Maior.
    Gt,
    /// Maior ou igual.
    Ge,
}

/// Tipo de janela.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WindowKind {
    /// Janelas disjuntas de tamanho fixo.
    Tumbling,
    /// Janelas sobrepostas (tamanho + passo).
    Sliding,
}

/// Função de agregação.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AggKind {
    /// Contagem.
    Count,
    /// Soma.
    Sum,
    /// Média.
    Avg,
    /// Mínimo.
    Min,
    /// Máximo.
    Max,
}

impl AggKind {
    /// Nome do campo de saída.
    pub fn as_str(self) -> &'static str {
        match self {
            AggKind::Count => "count",
            AggKind::Sum => "sum",
            AggKind::Avg => "avg",
            AggKind::Min => "min",
            AggKind::Max => "max",
        }
    }
}

/// Um nó como escrito no TOML (campos opcionais validados depois).
#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeSpec {
    /// Identificador único do nó.
    pub id: String,
    /// Tipo do nó.
    pub kind: NodeKind,
    /// Ids dos nós de entrada.
    #[serde(default)]
    pub inputs: Vec<String>,
    /// Tipo da fonte (`source`).
    pub source: Option<SourceKind>,
    /// Caminho de arquivo (fonte ou sink do tipo `file`).
    pub path: Option<String>,
    /// Registros embutidos (fonte `memory`).
    pub records: Option<Vec<Value>>,
    /// Campo com o tempo de evento em ms (padrão `ts`).
    pub time_field: Option<String>,
    /// Campos projetados (`map`).
    pub fields: Option<Vec<String>>,
    /// Campo usado por `filter`, `key_by` e agregações.
    pub field: Option<String>,
    /// Operador de comparação (`filter`).
    pub op: Option<CmpOp>,
    /// Valor de comparação (`filter`).
    pub value: Option<Value>,
    /// Tipo de janela (`window`).
    pub window: Option<WindowKind>,
    /// Tamanho da janela em ms.
    pub size: Option<u64>,
    /// Passo da janela deslizante em ms.
    pub slide: Option<u64>,
    /// Agregação (`window`).
    pub agg: Option<AggKind>,
    /// Tipo do sink.
    pub sink: Option<SinkKind>,
}

/// Documento completo de um job.
#[derive(Debug, Clone, Default, PartialEq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobSpec {
    /// Nome do job.
    pub name: String,
    /// Nós, na ordem de declaração.
    #[serde(default)]
    pub nodes: Vec<NodeSpec>,
}

impl JobSpec {
    /// Lê um job a partir de texto TOML.
    pub fn from_toml(text: &str) -> Result<JobSpec> {
        if text.len() > MAX_SPEC_BYTES {
            return Err(JobError::limit(
                "<toml>",
                format!("texto com {} bytes excede {MAX_SPEC_BYTES}", text.len()),
            ));
        }
        toml::from_str(text).map_err(|e| JobError::Parse(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn le_job_minimo() {
        let s = JobSpec::from_toml(
            "name = \"j\"\n[[nodes]]\nid = \"a\"\nkind = \"source\"\nsource = \"memory\"\nrecords = [{ts = 1, x = 2}]\n",
        )
        .unwrap();
        assert_eq!(s.name, "j");
        assert_eq!(s.nodes[0].kind, NodeKind::Source);
        assert_eq!(s.nodes[0].records.as_ref().unwrap().len(), 1);
        assert_eq!(s.nodes[0].records.as_ref().unwrap()[0]["x"], 2);
    }

    #[test]
    fn rejeita_campo_desconhecido_e_kind_invalido() {
        assert!(matches!(
            JobSpec::from_toml("name = \"j\"\nfoo = 1\n"),
            Err(JobError::Parse(_))
        ));
        assert!(matches!(
            JobSpec::from_toml("name = \"j\"\n[[nodes]]\nid = \"a\"\nkind = \"zzz\"\n"),
            Err(JobError::Parse(_))
        ));
        assert!(matches!(
            JobSpec::from_toml("name = [1"),
            Err(JobError::Parse(_))
        ));
    }

    #[test]
    fn limita_tamanho_do_texto() {
        let big = " ".repeat(MAX_SPEC_BYTES + 1);
        assert!(matches!(
            JobSpec::from_toml(&big),
            Err(JobError::Limit { .. })
        ));
    }

    #[test]
    fn nomes_textuais() {
        assert_eq!(NodeKind::KeyBy.as_str(), "key_by");
        assert_eq!(AggKind::Avg.as_str(), "avg");
    }
}
