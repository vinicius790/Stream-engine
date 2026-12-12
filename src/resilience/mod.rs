//! Resiliência industrial: Circuit Breaker, Dead-Letter Queue, Rate Limiter adaptativo e Engenharia de Caos determinística.

pub mod dlq_breaker;
pub mod fault_injector;
pub mod rate_limiter;

pub use dlq_breaker::*;
pub use fault_injector::*;
pub use rate_limiter::*;
