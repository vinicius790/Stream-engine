//! Erros do módulo `udf`, sempre acompanhados de posição `linha:coluna`.

use std::fmt;
use thiserror::Error;

/// Posição no código-fonte (1-based; colunas contadas em caracteres).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, PartialOrd, Ord)]
pub struct Pos {
    /// Linha (começa em 1).
    pub line: u32,
    /// Coluna (começa em 1).
    pub col: u32,
}

impl Pos {
    /// Cria uma posição.
    pub const fn new(line: u32, col: u32) -> Self {
        Self { line, col }
    }
}

impl fmt::Display for Pos {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.line, self.col)
    }
}

/// Erro de compilação ou execução de uma UDF.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum UdfError {
    /// Erro léxico (caractere ou literal inválido).
    #[error("{pos}: erro léxico: {msg}")]
    Lex {
        /// Posição do erro.
        pos: Pos,
        /// Descrição.
        msg: String,
    },
    /// Erro sintático.
    #[error("{pos}: erro de sintaxe: {msg}")]
    Parse {
        /// Posição do erro.
        pos: Pos,
        /// Descrição.
        msg: String,
    },
    /// Erro do verificador estático de tipos.
    #[error("{pos}: erro de tipo: {msg}")]
    Type {
        /// Posição do erro.
        pos: Pos,
        /// Descrição.
        msg: String,
    },
    /// Erro interno de compilação para bytecode.
    #[error("{pos}: erro de compilação: {msg}")]
    Compile {
        /// Posição do erro.
        pos: Pos,
        /// Descrição.
        msg: String,
    },
    /// Erro em tempo de execução (divisão por zero, estouro, tipo dinâmico...).
    #[error("{pos}: erro de execução: {msg}")]
    Runtime {
        /// Posição do erro.
        pos: Pos,
        /// Descrição.
        msg: String,
    },
    /// O combustível (orçamento de instruções) acabou.
    #[error("{pos}: combustível esgotado")]
    FuelExhausted {
        /// Posição da instrução que não pôde executar.
        pos: Pos,
    },
    /// Um limite configurado (pilha, string, código, profundidade...) foi excedido.
    #[error("{pos}: limite excedido: {what}")]
    LimitExceeded {
        /// Posição do erro.
        pos: Pos,
        /// Qual limite.
        what: String,
    },
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, UdfError>;

impl UdfError {
    /// Erro léxico.
    pub fn lex(pos: Pos, msg: impl Into<String>) -> Self {
        Self::Lex {
            pos,
            msg: msg.into(),
        }
    }
    /// Erro sintático.
    pub fn parse(pos: Pos, msg: impl Into<String>) -> Self {
        Self::Parse {
            pos,
            msg: msg.into(),
        }
    }
    /// Erro de tipo.
    pub fn type_err(pos: Pos, msg: impl Into<String>) -> Self {
        Self::Type {
            pos,
            msg: msg.into(),
        }
    }
    /// Erro de compilação.
    pub fn compile(pos: Pos, msg: impl Into<String>) -> Self {
        Self::Compile {
            pos,
            msg: msg.into(),
        }
    }
    /// Erro de execução.
    pub fn runtime(pos: Pos, msg: impl Into<String>) -> Self {
        Self::Runtime {
            pos,
            msg: msg.into(),
        }
    }
    /// Limite excedido.
    pub fn limit(pos: Pos, what: impl Into<String>) -> Self {
        Self::LimitExceeded {
            pos,
            what: what.into(),
        }
    }
    /// Posição associada ao erro.
    pub fn pos(&self) -> Pos {
        match self {
            Self::Lex { pos, .. }
            | Self::Parse { pos, .. }
            | Self::Type { pos, .. }
            | Self::Compile { pos, .. }
            | Self::Runtime { pos, .. }
            | Self::FuelExhausted { pos }
            | Self::LimitExceeded { pos, .. } => *pos,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_inclui_posicao() {
        let e = UdfError::runtime(Pos::new(3, 7), "boom");
        assert_eq!(e.to_string(), "3:7: erro de execução: boom");
        assert_eq!(e.pos(), Pos::new(3, 7));
    }

    #[test]
    fn todas_as_variantes_expoem_pos() {
        let p = Pos::new(1, 2);
        let all = [
            UdfError::lex(p, "a"),
            UdfError::parse(p, "a"),
            UdfError::type_err(p, "a"),
            UdfError::compile(p, "a"),
            UdfError::runtime(p, "a"),
            UdfError::FuelExhausted { pos: p },
            UdfError::limit(p, "a"),
        ];
        for e in all {
            assert_eq!(e.pos(), p);
            assert!(e.to_string().starts_with("1:2:"));
        }
    }

    #[test]
    fn pos_default_e_ordem() {
        assert_eq!(Pos::default(), Pos::new(0, 0));
        assert!(Pos::new(1, 9) < Pos::new(2, 1));
    }
}
