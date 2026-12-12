//! Esquema, valores e lotes de dados do formato SEF.

use super::error::{FormatError, Result};
use std::cmp::Ordering;
use std::collections::HashSet;

/// Número máximo de colunas aceito em um esquema.
pub const MAX_COLUMNS: usize = 4096;
/// Tamanho máximo, em bytes, do nome de uma coluna.
pub const MAX_NAME_BYTES: usize = 1024;

/// Tipo lógico de uma coluna.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DataType {
    /// Inteiro de 64 bits com sinal.
    Int64,
    /// Ponto flutuante de 64 bits.
    Float64,
    /// Booleano.
    Bool,
    /// Texto UTF-8.
    Utf8,
}

impl DataType {
    /// Tag de 1 byte usada no footer.
    pub fn tag(self) -> u8 {
        match self {
            DataType::Int64 => 0,
            DataType::Float64 => 1,
            DataType::Bool => 2,
            DataType::Utf8 => 3,
        }
    }

    /// Converte uma tag no tipo correspondente.
    pub fn from_tag(tag: u8) -> Result<Self> {
        match tag {
            0 => Ok(DataType::Int64),
            1 => Ok(DataType::Float64),
            2 => Ok(DataType::Bool),
            3 => Ok(DataType::Utf8),
            t => Err(FormatError::Corrupt(format!(
                "tag de tipo desconhecida: {t}"
            ))),
        }
    }
}

/// Descrição de uma coluna.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    /// Nome da coluna (único no esquema).
    pub name: String,
    /// Tipo da coluna.
    pub dtype: DataType,
    /// Se a coluna aceita nulos.
    pub nullable: bool,
}

impl Field {
    /// Cria uma coluna.
    pub fn new(name: impl Into<String>, dtype: DataType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            dtype,
            nullable,
        }
    }
}

/// Esquema: lista ordenada de colunas com nomes únicos.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Schema {
    fields: Vec<Field>,
}

impl Schema {
    /// Cria e valida um esquema (não vazio, nomes únicos e dentro dos limites).
    pub fn new(fields: Vec<Field>) -> Result<Self> {
        if fields.is_empty() {
            return Err(FormatError::Schema("esquema sem colunas".into()));
        }
        if fields.len() > MAX_COLUMNS {
            return Err(FormatError::LimitExceeded(format!(
                "mais de {MAX_COLUMNS} colunas"
            )));
        }
        let mut seen = HashSet::new();
        for f in &fields {
            if f.name.is_empty() || f.name.len() > MAX_NAME_BYTES {
                return Err(FormatError::Schema(format!(
                    "nome de coluna inválido: {:?}",
                    f.name
                )));
            }
            if !seen.insert(f.name.as_str()) {
                return Err(FormatError::Schema(format!("coluna duplicada: {}", f.name)));
            }
        }
        Ok(Self { fields })
    }

    /// Colunas do esquema.
    pub fn fields(&self) -> &[Field] {
        &self.fields
    }

    /// Número de colunas.
    pub fn len(&self) -> usize {
        self.fields.len()
    }

    /// Indica se não há colunas.
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    /// Índice da coluna com o nome dado.
    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|f| f.name == name)
    }
}

/// Valor de uma célula.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum Value {
    /// Ausência de valor.
    #[default]
    Null,
    /// Inteiro de 64 bits.
    Int64(i64),
    /// Ponto flutuante de 64 bits.
    Float64(f64),
    /// Booleano.
    Bool(bool),
    /// Texto.
    Utf8(String),
}

impl Value {
    /// Tipo do valor (`None` para `Null`).
    pub fn data_type(&self) -> Option<DataType> {
        match self {
            Value::Null => None,
            Value::Int64(_) => Some(DataType::Int64),
            Value::Float64(_) => Some(DataType::Float64),
            Value::Bool(_) => Some(DataType::Bool),
            Value::Utf8(_) => Some(DataType::Utf8),
        }
    }

    /// Indica se o valor é nulo.
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// Compara dois valores do mesmo tipo; `None` se incomparáveis (tipos
    /// diferentes, nulos ou NaN).
    pub fn compare(&self, other: &Value) -> Option<Ordering> {
        match (self, other) {
            (Value::Int64(a), Value::Int64(b)) => Some(a.cmp(b)),
            (Value::Float64(a), Value::Float64(b)) => a.partial_cmp(b),
            (Value::Bool(a), Value::Bool(b)) => Some(a.cmp(b)),
            (Value::Utf8(a), Value::Utf8(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }
}

/// Coluna materializada.
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    /// Descrição da coluna.
    pub field: Field,
    /// Valores, um por linha.
    pub values: Vec<Value>,
}

/// Lote de colunas com o mesmo número de linhas.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Batch {
    /// Número de linhas.
    pub num_rows: usize,
    /// Colunas, na ordem da projeção.
    pub columns: Vec<Column>,
}

impl Batch {
    /// Busca uma coluna pelo nome.
    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|c| c.field.name == name)
    }

    /// Materializa a linha `i` (vazia se fora do intervalo).
    pub fn row(&self, i: usize) -> Vec<Value> {
        self.columns
            .iter()
            .filter_map(|c| c.values.get(i).cloned())
            .collect()
    }

    /// Materializa todas as linhas.
    pub fn rows(&self) -> Vec<Vec<Value>> {
        (0..self.num_rows).map(|i| self.row(i)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(n: &str) -> Field {
        Field::new(n, DataType::Int64, false)
    }

    #[test]
    fn schema_validation() {
        assert!(Schema::new(vec![]).is_err());
        assert!(Schema::new(vec![f("a"), f("a")]).is_err());
        assert!(Schema::new(vec![f("")]).is_err());
        let long = "x".repeat(MAX_NAME_BYTES + 1);
        assert!(Schema::new(vec![f(&long)]).is_err());
        let many: Vec<Field> = (0..=MAX_COLUMNS).map(|i| f(&format!("c{i}"))).collect();
        assert!(matches!(
            Schema::new(many),
            Err(FormatError::LimitExceeded(_))
        ));
        let s = Schema::new(vec![f("a"), f("b")]).unwrap();
        assert_eq!(s.len(), 2);
        assert!(!s.is_empty());
        assert_eq!(s.index_of("b"), Some(1));
        assert_eq!(s.index_of("z"), None);
    }

    #[test]
    fn dtype_tags_roundtrip() {
        for t in [
            DataType::Int64,
            DataType::Float64,
            DataType::Bool,
            DataType::Utf8,
        ] {
            assert_eq!(DataType::from_tag(t.tag()).unwrap(), t);
        }
        assert!(DataType::from_tag(9).is_err());
    }

    #[test]
    fn value_compare() {
        assert_eq!(
            Value::Int64(1).compare(&Value::Int64(2)),
            Some(Ordering::Less)
        );
        assert_eq!(Value::Int64(1).compare(&Value::Float64(1.0)), None);
        assert_eq!(Value::Float64(f64::NAN).compare(&Value::Float64(1.0)), None);
        assert_eq!(Value::Null.compare(&Value::Null), None);
        assert_eq!(
            Value::Utf8("a".into()).compare(&Value::Utf8("b".into())),
            Some(Ordering::Less)
        );
        assert!(Value::default().is_null());
        assert_eq!(Value::Bool(true).data_type(), Some(DataType::Bool));
    }

    #[test]
    fn batch_rows() {
        let b = Batch {
            num_rows: 2,
            columns: vec![Column {
                field: f("a"),
                values: vec![Value::Int64(1), Value::Int64(2)],
            }],
        };
        assert_eq!(b.rows(), vec![vec![Value::Int64(1)], vec![Value::Int64(2)]]);
        assert!(b.column("a").is_some());
        assert!(b.column("q").is_none());
        assert!(b.row(5).is_empty());
    }
}
