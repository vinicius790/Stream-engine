//! Métricas de roteamento: contadores monotônicos e medidores instantâneos.

use std::fmt;

/// Soma `n` a um contador sem estourar (satura em `u64::MAX`).
pub(super) fn bump(counter: &mut u64, n: u64) {
    *counter = counter.saturating_add(n);
}

/// Contadores acumulados desde a criação do roteador e medidores do instante.
///
/// Os campos `subscriptions`, `subscribers`, `retained_topics` e `queued` são
/// medidores preenchidos apenas em `Router::metrics`; os demais só crescem.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RouterMetrics {
    /// Publicações aceitas.
    pub published: u64,
    /// Publicações recusadas (tópico inválido, payload grande demais...).
    pub publish_errors: u64,
    /// Assinaturas que casaram por tópico (antes de predicados e deduplicação).
    pub matched: u64,
    /// Entregas que entraram em alguma fila (publicações ao vivo).
    pub delivered: u64,
    /// Casamentos descartados por o assinante já ser alvo da mesma mensagem.
    pub deduplicated: u64,
    /// Assinaturas descartadas por predicado de conteúdo falso.
    pub predicate_filtered: u64,
    /// Entregas feitas por assinaturas compartilhadas.
    pub shared_deliveries: u64,
    /// Publicações sem nenhum destinatário.
    pub unroutable: u64,
    /// Itens antigos descartados por estouro de fila.
    pub dropped_oldest: u64,
    /// Itens novos descartados por estouro de fila.
    pub dropped_newest: u64,
    /// Itens recusados por fila cheia (política `Reject`).
    pub rejected: u64,
    /// Mensagens retidas guardadas.
    pub retained_stored: u64,
    /// Retidas apagadas por publicação retida com payload `null`.
    pub retained_cleared: u64,
    /// Retidas despejadas pelo teto.
    pub retained_evicted: u64,
    /// Retidas entregues ao assinar.
    pub retained_delivered: u64,
    /// Chamadas de assinatura bem-sucedidas.
    pub subscribes: u64,
    /// Assinaturas removidas.
    pub unsubscribes: u64,
    /// Medidor: assinaturas ativas.
    pub subscriptions: usize,
    /// Medidor: assinantes registrados.
    pub subscribers: usize,
    /// Medidor: tópicos com mensagem retida.
    pub retained_topics: usize,
    /// Medidor: mensagens aguardando nas filas.
    pub queued: usize,
}

impl RouterMetrics {
    /// Total de mensagens perdidas por estouro de fila.
    pub fn total_dropped(&self) -> u64 {
        self.dropped_oldest
            .saturating_add(self.dropped_newest)
            .saturating_add(self.rejected)
    }

    /// Fração de destinos entregues entre entregas e perdas (1.0 sem tráfego).
    pub fn delivery_ratio(&self) -> f64 {
        let lost = self.total_dropped();
        let total = self.delivered.saturating_add(lost);
        if total == 0 {
            1.0
        } else {
            self.delivered as f64 / total as f64
        }
    }
}

impl fmt::Display for RouterMetrics {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "publicadas={} erros={} casadas={} entregues={} dedup={} predicado={} compartilhadas={} sem_destino={}",
            self.published,
            self.publish_errors,
            self.matched,
            self.delivered,
            self.deduplicated,
            self.predicate_filtered,
            self.shared_deliveries,
            self.unroutable
        )?;
        writeln!(
            f,
            "descartadas_antigas={} descartadas_novas={} recusadas={} retidas(guardadas={} apagadas={} despejadas={} entregues={})",
            self.dropped_oldest,
            self.dropped_newest,
            self.rejected,
            self.retained_stored,
            self.retained_cleared,
            self.retained_evicted,
            self.retained_delivered
        )?;
        write!(
            f,
            "assinaturas={} assinantes={} retidas_ativas={} em_fila={}",
            self.subscriptions, self.subscribers, self.retained_topics, self.queued
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bump_saturates() {
        let mut c = u64::MAX - 1;
        bump(&mut c, 5);
        assert_eq!(c, u64::MAX);
        let mut d = 0;
        bump(&mut d, 3);
        assert_eq!(d, 3);
    }

    #[test]
    fn totals_and_ratio() {
        let mut m = RouterMetrics::default();
        assert_eq!(m.delivery_ratio(), 1.0);
        m.delivered = 6;
        m.dropped_oldest = 1;
        m.dropped_newest = 2;
        m.rejected = 1;
        assert_eq!(m.total_dropped(), 4);
        assert!((m.delivery_ratio() - 0.6).abs() < 1e-12);
        m.delivered = u64::MAX;
        m.rejected = u64::MAX;
        assert_eq!(m.total_dropped(), u64::MAX);
        assert!(m.delivery_ratio().is_finite());
    }

    #[test]
    fn display_lists_every_group() {
        let m = RouterMetrics {
            published: 2,
            subscribers: 3,
            ..RouterMetrics::default()
        };
        let s = m.to_string();
        assert!(s.contains("publicadas=2"));
        assert!(s.contains("assinantes=3"));
        assert_eq!(s.lines().count(), 3);
    }
}
