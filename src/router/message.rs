//! Mensagens roteadas, entregas em fila e identificadores de assinatura.

use std::fmt;
use std::sync::Arc;

use serde_json::Value;

/// Identificador estável de uma assinatura (atribuído pelo roteador).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct SubscriptionId(pub u64);

impl SubscriptionId {
    /// Valor numérico do identificador.
    pub fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for SubscriptionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "sub-{}", self.0)
    }
}

/// Mensagem publicada em um tópico, com payload JSON.
///
/// O instante `ts` é sempre fornecido por quem publica (relógio injetado);
/// `seq` é atribuído pelo roteador e cresce estritamente a cada publicação.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Message {
    /// Número de sequência atribuído pelo roteador.
    pub seq: u64,
    /// Nome do tópico (sem curingas).
    pub topic: String,
    /// Conteúdo da mensagem.
    pub payload: Value,
    /// Se a publicação pediu retenção.
    pub retain: bool,
    /// Instante da publicação (milissegundos, injetado).
    pub ts: u64,
}

/// Item entregue a uma fila de assinante.
///
/// A mensagem é compartilhada via `Arc`: publicar para N assinantes não
/// copia o payload N vezes.
#[derive(Debug, Clone, PartialEq)]
pub struct Delivery {
    /// Mensagem entregue.
    pub message: Arc<Message>,
    /// Assinatura que originou a entrega (a de menor id quando há várias).
    pub subscription: SubscriptionId,
    /// `true` quando a entrega veio do repositório de retidas ao assinar.
    pub retained: bool,
}

/// Estima o tamanho serializado de um valor JSON, em bytes.
///
/// É uma estimativa barata e monotônica (não serializa de fato) usada para
/// limitar a memória de payloads. A travessia é iterativa, então não há risco
/// de estouro de pilha em valores muito aninhados.
pub fn estimate_payload_size(value: &Value) -> usize {
    let mut total = 0usize;
    let mut stack = vec![value];
    while let Some(v) = stack.pop() {
        let add = match v {
            Value::Null => 4,
            Value::Bool(_) => 5,
            Value::Number(_) => 20,
            Value::String(s) => s.len().saturating_add(2),
            Value::Array(items) => {
                stack.extend(items.iter());
                items.len().saturating_add(2)
            }
            Value::Object(map) => {
                for (key, child) in map.iter() {
                    total = total.saturating_add(key.len().saturating_add(4));
                    stack.push(child);
                }
                2
            }
        };
        total = total.saturating_add(add);
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn subscription_id_display_and_order() {
        assert_eq!(SubscriptionId(7).to_string(), "sub-7");
        assert_eq!(SubscriptionId(7).get(), 7);
        assert!(SubscriptionId(1) < SubscriptionId(2));
        assert_eq!(SubscriptionId::default(), SubscriptionId(0));
    }

    #[test]
    fn size_estimate_is_monotonic() {
        let small = estimate_payload_size(&json!("a"));
        let big = estimate_payload_size(&json!("aaaaaaaaaaaaaaaa"));
        assert!(big > small);
        let nested = estimate_payload_size(&json!({"a": [1, 2, 3], "b": {"c": "xyz"}}));
        assert!(nested > estimate_payload_size(&json!({"a": [1]})));
        assert_eq!(estimate_payload_size(&Value::Null), 4);
    }

    #[test]
    fn size_estimate_handles_deep_nesting_without_recursion() {
        let mut v = Value::Null;
        for _ in 0..50_000 {
            v = Value::Array(vec![v]);
        }
        let est = estimate_payload_size(&v);
        assert!(est >= 50_000);
        // Evita o `Drop` recursivo profundo de `Value` no fim do teste.
        let mut cur = v;
        while let Value::Array(mut items) = cur {
            cur = items.pop().unwrap_or(Value::Null);
        }
    }

    #[test]
    fn delivery_shares_the_message() {
        let msg = Arc::new(Message {
            seq: 1,
            topic: "a/b".into(),
            payload: json!({"x": 1}),
            retain: false,
            ts: 10,
        });
        let d = Delivery {
            message: Arc::clone(&msg),
            subscription: SubscriptionId(3),
            retained: false,
        };
        assert_eq!(Arc::strong_count(&msg), 2);
        assert_eq!(d.clone().message.topic, "a/b");
    }
}
