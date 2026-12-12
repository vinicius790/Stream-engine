//! Async I/O (backpressure, ordenação, timeout) e Broadcast State.
//! Cobre `AC-ASYNC-IO` (filtro `async_`) e `AC-BROADCAST` do `qa/CANONICAL-AC-PACK.md`.

use stream_engine::operator::{never, ready_after, AsyncIo, AsyncResult, OutputMode};
use stream_engine::state::{BroadcastConnect, Connected};

#[test]
fn async_backpressure_buffer_by_caller_then_flush() {
    // Latência = input % 10 ticks; resultado = input * 2.
    let lookup = (|x: &u32| ready_after(u64::from(x % 10)), |x: &u32| x * 2);
    let mut io = AsyncIo::new(lookup, OutputMode::Unordered, 2, 100);

    io.submit(13).unwrap();
    io.submit(11).unwrap();
    assert!(io.is_full());

    // Fila cheia: o input volta para o chamador, que o retém num buffer próprio.
    let mut held = Vec::new();
    match io.submit(12) {
        Err(bp) => held.push(bp.into_inner()),
        Ok(()) => panic!("capacidade 2 deveria recusar o terceiro input"),
    }
    assert_eq!(held, vec![12]);
    assert_eq!(io.rejected_count(), 1);
    assert_eq!(io.in_flight(), 2);

    // t=1: "11" completa (unordered) e libera um slot.
    let first = io.advance(1);
    assert_eq!(first, vec![(11, AsyncResult::Completed(22))]);
    for input in held.drain(..) {
        io.submit(input).unwrap(); // resolve em t=1+2=3
    }
    assert!(io.advance(1).is_empty()); // t=2: nada pronto

    // flush: avança até t=3; "13" e "12" resolvem juntos, em ordem de submissão.
    let rest = io.flush();
    assert_eq!(
        rest,
        vec![
            (13, AsyncResult::Completed(26)),
            (12, AsyncResult::Completed(24))
        ]
    );
    assert_eq!(io.now(), 3);
    assert!(io.is_idle());
    assert_eq!(io.completed_count(), 3);
    assert_eq!(io.timeout_count(), 0);
}

#[test]
fn async_ordered_timeout_blocks_then_releases() {
    // "0" nunca completa; os demais completam em `input` ticks.
    let lookup = (
        |x: &u32| {
            if *x == 0 {
                never()
            } else {
                ready_after(u64::from(*x))
            }
        },
        |x: &u32| format!("v{x}"),
    );
    let mut io = AsyncIo::new(lookup, OutputMode::Ordered, 3, 5);
    for x in [0, 1, 2] {
        io.submit(x).unwrap();
    }

    // "1" e "2" já completaram, mas a cabeça "0" está pendente: nada sai.
    assert!(io.advance(2).is_empty());
    assert!(io.advance(2).is_empty());
    assert_eq!(io.in_flight(), 3);

    // t=5: a cabeça expira (resultado definido) e libera os de trás, em ordem.
    let out = io.advance(1);
    assert_eq!(
        out,
        vec![
            (0, AsyncResult::Timeout),
            (1, AsyncResult::Completed("v1".to_string())),
            (2, AsyncResult::Completed("v2".to_string())),
        ]
    );
    assert!(out[0].1.is_timeout());
    assert_eq!(io.timeout_count(), 1);
    assert_eq!(io.completed_count(), 2);
    assert!(io.is_idle());
}

#[test]
fn async_process_all_handles_backpressure_internally() {
    let lookup = (|x: &u32| ready_after(u64::from(*x)), |x: &u32| x + 100);
    let mut io = AsyncIo::new(lookup, OutputMode::Ordered, 2, 10);
    let out = io.process_all(vec![4, 1, 2, 0]);
    let inputs: Vec<u32> = out.iter().map(|(i, _)| *i).collect();
    assert_eq!(inputs, vec![4, 1, 2, 0]);
    assert!(out.iter().all(|(i, r)| r.completed() == Some(&(i + 100))));
    assert!(io.rejected_count() > 0);
    assert!(io.is_idle());
}

#[test]
fn keyed_side_sees_latest_broadcast_rules() {
    let mut connector: BroadcastConnect<&str, i64> = BroadcastConnect::new();
    let elements = vec![
        Connected::Broadcast(("limit", Some(100))),
        Connected::Keyed(("u1", 50)),
        Connected::Keyed(("u2", 150)),
        Connected::Broadcast(("limit", Some(200))),
        Connected::Keyed(("u2", 150)),
        Connected::Broadcast(("limit", None)),
        Connected::Keyed(("u1", 50)),
    ];

    // Alerta se o valor excede o limite vigente; registra a versão vista.
    let out = connector.process_all(elements, |(user, amount), rules| {
        let alert = rules.get(&"limit").is_some_and(|limit| amount > *limit);
        (user, alert, rules.version())
    });

    assert_eq!(
        out,
        vec![
            ("u1", false, 1),
            ("u2", true, 1),
            ("u2", false, 2), // limite atualizado para 200
            ("u1", false, 3), // regra removida
        ]
    );
    assert_eq!(connector.state().version(), 3);
    assert!(connector.state().is_empty());

    // Atualização direta também é vista imediatamente pelo lado keyed.
    connector.update_rule("limit", 10);
    let alert = connector.process_keyed(50, |amount, rules| {
        rules.get(&"limit").is_some_and(|limit| amount > *limit)
    });
    assert!(alert);
    assert_eq!(connector.read_only().version(), 4);
}
