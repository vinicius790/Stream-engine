//! Showcase V3.0: Detecção de fraude em tempo real com CEP NFA, Deduplicação e Circuit Breaker.

use stream_engine::operator::{CepOperator, CepPattern, DedupOutcome, DeduplicationOperator};
use stream_engine::resilience::{CircuitBreaker, DeadLetterQueue, DeadLetterRecord};

#[derive(Debug, Clone, PartialEq, Eq)]
struct TxEvent {
    tx_id: &'static str,
    kind: &'static str,
    amount_cents: i64,
}

fn main() {
    let mut dedup = DeduplicationOperator::new(60_000);
    let mut breaker = CircuitBreaker::new(3, 5_000, 1);
    let mut dlq = DeadLetterQueue::new(128);

    let pattern = CepPattern::begin("small_probe", |e: &TxEvent| {
        e.kind == "card_auth" && e.amount_cents <= 500
    })
    .followed_by("high_value_drain", |e: &TxEvent| {
        e.kind == "wire_transfer" && e.amount_cents >= 100_000
    })
    .within(30_000);

    let mut cep = CepOperator::new(pattern);

    let stream = vec![
        (
            "acct-42",
            TxEvent {
                tx_id: "tx-1",
                kind: "card_auth",
                amount_cents: 100,
            },
            1_000,
        ),
        (
            "acct-42",
            TxEvent {
                tx_id: "tx-1",
                kind: "card_auth",
                amount_cents: 100,
            },
            1_050,
        ),
        (
            "acct-42",
            TxEvent {
                tx_id: "tx-2",
                kind: "wire_transfer",
                amount_cents: 250_000,
            },
            12_000,
        ),
    ];

    for (account, ev, ts) in stream {
        if dedup.check_and_record(ev.tx_id, ts) == DedupOutcome::Duplicate {
            continue;
        }
        if !breaker.allow_request(ts) {
            dlq.push(DeadLetterRecord {
                payload: ev,
                reason: "circuit_open".into(),
                timestamp_ms: ts,
                attempts: 1,
            });
            continue;
        }
        let (matches, _timeouts) = cep.process(account, ev, ts);
        for m in matches {
            breaker.record_success();
            println!(
                "ALERTA CEP [conta={}]: sequência suspeita detectada em [{}..={}ms] ({} eventos)",
                m.key,
                m.start_ts,
                m.end_ts,
                m.events.len()
            );
        }
    }
}
