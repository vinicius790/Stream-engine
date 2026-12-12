//! Motor de expressões relacionais tipadas, parser SQL, TVFs de janela, janelas OVER, otimizador lógico e planejador físico para Streaming SQL.

pub mod expr;
pub mod lexer_parser;
pub mod optimizer;
pub mod over_window;
pub mod physical_planner;
pub mod window_tvf;

pub use expr::*;
pub use optimizer::*;

pub mod sef_catalog;
pub mod streaming_engine;
