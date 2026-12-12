//! Testes de integração e validação matemática para o algoritmo Two-Stacks SABA
//! (Sliding-window Aggregation with Two Stacks).
//!
//! Conforme ADR-029 e TASK-022 do Plano Mestre de Arquitetura de Expansão Industrial.

use stream_engine::operator::saba::{
    NaiveSlidingWindow, SabaSlidingWindow, TwoStacksQueue, TwoStacksWindowAccumulator,
};
use stream_engine::types::{Offset, Record};

#[test]
fn test_integration_two_stacks_basic_fifo() {
    let mut q = TwoStacksQueue::new(|a: &i64, b: &i64| a + b);
    assert!(q.is_empty());
    assert_eq!(q.len(), 0);

    q.push(10);
    q.push(20);
    q.push(30);

    assert_eq!(q.len(), 3);
    assert_eq!(q.query(), Some(60));

    assert_eq!(q.pop(), Some(10));
    assert_eq!(q.len(), 2);
    assert_eq!(q.query(), Some(50));

    q.push(40);
    assert_eq!(q.len(), 3);
    assert_eq!(q.query(), Some(90));

    assert_eq!(q.pop(), Some(20));
    assert_eq!(q.pop(), Some(30));
    assert_eq!(q.pop(), Some(40));
    assert_eq!(q.pop(), None);
    assert!(q.is_empty());
    assert_eq!(q.query(), None);
}

#[test]
fn test_integration_two_stacks_accumulator_adr029() {
    let mut acc = TwoStacksWindowAccumulator::new(|a: &i64, b: &i64| *a.min(b));
    for x in &[50, 40, 60, 20, 80, 10, 90] {
        acc.push(*x);
    }
    assert_eq!(acc.query(), Some(10));

    // Desempilha 50, 40, 60, 20
    assert_eq!(acc.pop(), Some(50));
    assert_eq!(acc.pop(), Some(40));
    assert_eq!(acc.pop(), Some(60));
    assert_eq!(acc.pop(), Some(20));

    // Restam [80, 10, 90] -> min = 10
    assert_eq!(acc.query(), Some(10));

    // Desempilha 80, 10
    assert_eq!(acc.pop(), Some(80));
    assert_eq!(acc.pop(), Some(10));

    // Resta [90] -> min = 90
    assert_eq!(acc.query(), Some(90));
}

#[test]
fn test_integration_equivalence_differential_randomized() {
    let mut saba = TwoStacksQueue::new(|a: &i64, b: &i64| *a.max(b));
    let mut naive = NaiveSlidingWindow::new(|a: &i64, b: &i64| *a.max(b));

    let mut state: u64 = 88172645463325252;
    let mut next_rand = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };

    for _ in 0..10_000 {
        let op = next_rand() % 100;
        if op < 60 || saba.is_empty() {
            let val = (next_rand() % 10_000) as i64;
            saba.push(val);
            naive.push(val);
        } else {
            let s_pop = saba.pop();
            let n_pop = naive.pop();
            assert_eq!(s_pop, n_pop);
        }

        assert_eq!(saba.len(), naive.len());
        assert_eq!(saba.query(), naive.query());
    }
}

#[test]
fn test_integration_saba_sliding_operator_stream() {
    let mut op = SabaSlidingWindow::max(4, 2).expect("configuração de janela válida");

    let records = vec![
        Record::new("sensor-1", 10, 1000, Offset::new(0, 1)),
        Record::new("sensor-1", 50, 1100, Offset::new(0, 2)),
        Record::new("sensor-1", 30, 1200, Offset::new(0, 3)),
        Record::new("sensor-1", 70, 1300, Offset::new(0, 4)), // Janela 1 cheia (size 4, slide 2)
        Record::new("sensor-1", 20, 1400, Offset::new(0, 5)),
        Record::new("sensor-1", 90, 1500, Offset::new(0, 6)), // Janela 2 (size 4, slide 2)
    ];

    let mut all_results = Vec::new();
    for r in &records {
        all_results.extend(op.on_record(r));
    }

    assert_eq!(all_results.len(), 2);
    // Janela 1: [10, 50, 30, 70] -> max = 70
    assert_eq!(all_results[0].aggregate, 70);
    assert_eq!(all_results[0].window_start, 1000);

    // Janela 2: [30, 70, 20, 90] -> max = 90
    assert_eq!(all_results[1].aggregate, 90);
    assert_eq!(all_results[1].window_start, 1200);
}
