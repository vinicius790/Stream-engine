//! Testes de integração do roteador por tópico e conteúdo.

use serde_json::{json, Value};
use stream_engine::router::{
    topic_matches, OverflowPolicy, Predicate, QueueConfig, Router, RouterConfig, RouterError,
    SubscribeOptions, Trie,
};

fn router() -> Router {
    Router::new(RouterConfig::default()).expect("config")
}

fn add(r: &mut Router, name: &str, cap: usize, policy: OverflowPolicy) {
    r.register(name, QueueConfig::new(cap, policy))
        .expect("registro");
}

fn sub(r: &mut Router, who: &str, filter: &str) {
    r.subscribe(who, filter, SubscribeOptions::default())
        .expect("assinatura");
}

fn topics(r: &mut Router, who: &str) -> Vec<String> {
    r.drain(who, usize::MAX)
        .expect("drain")
        .into_iter()
        .map(|d| d.message.topic.clone())
        .collect()
}

#[test]
fn mqtt_spec_wildcard_table() {
    let cases: [(&str, &str, bool); 24] = [
        ("sport/tennis/player1/#", "sport/tennis/player1", true),
        (
            "sport/tennis/player1/#",
            "sport/tennis/player1/ranking",
            true,
        ),
        ("sport/#", "sport", true),
        ("#", "any/thing/at/all", true),
        ("#", "$SYS/broker", false),
        ("+/+", "/finance", true),
        ("/+", "/finance", true),
        ("+", "/finance", false),
        ("sport/+", "sport", false),
        ("sport/+", "sport/", true),
        ("sport/tennis/+", "sport/tennis/player1/ranking", false),
        ("$SYS/#", "$SYS/broker/load", true),
        ("+/monitor/Clients", "$SYS/monitor/Clients", false),
        ("$SYS/monitor/+", "$SYS/monitor/Clients", true),
        ("a//b", "a//b", true),
        ("a/+/b", "a//b", true),
        ("a/b", "a/B", false),
        ("a/#", "a/", true),
        ("+/+/+", "a/b", false),
        ("a", "a/b", false),
        ("a/b", "a", false),
        ("#", "/", true),
        ("a/+", "a/$x", true),
        ("sport/#", "sports", false),
    ];
    for (f, t, want) in cases {
        assert_eq!(topic_matches(f, t), Ok(want), "{f} vs {t}");
    }
}

#[test]
fn invalid_filters_and_topics_are_rejected() {
    for f in ["", "a#", "a+/b", "a/#/b", "#/a", "a/b#"] {
        assert!(
            matches!(topic_matches(f, "a"), Err(RouterError::InvalidFilter(_))),
            "{f:?}"
        );
    }
    for t in ["", "a/+", "#", "a\0"] {
        assert!(
            matches!(topic_matches("#", t), Err(RouterError::InvalidTopic(_))),
            "{t:?}"
        );
    }
}

#[test]
fn trie_is_usable_standalone() {
    use stream_engine::router::{Filter, Topic, TopicLimits};
    let l = TopicLimits::default();
    let mut t = Trie::new();
    t.insert(&Filter::new("a/+", &l).expect("f"), 1u8);
    t.insert(&Filter::new("a/#", &l).expect("f"), 2u8);
    let topic = Topic::new("a/b", &l).expect("t");
    let mut hits: Vec<u8> = t.matching(&topic).into_iter().copied().collect();
    hits.sort_unstable();
    assert_eq!(hits, vec![1, 2]);
}

#[test]
fn end_to_end_pubsub_with_dedup_and_unsubscribe() {
    let mut r = router();
    add(&mut r, "alice", 16, OverflowPolicy::DropOldest);
    add(&mut r, "bob", 16, OverflowPolicy::DropOldest);
    sub(&mut r, "alice", "building/+/temp");
    sub(&mut r, "alice", "building/#");
    let b1 = r
        .subscribe("bob", "building/floor1/temp", SubscribeOptions::default())
        .expect("ok");
    let rep = r
        .publish("building/floor1/temp", json!(21), false, 100)
        .expect("ok");
    assert_eq!((rep.matched, rep.delivered), (2, 2));
    assert_eq!(topics(&mut r, "alice"), ["building/floor1/temp"]);
    r.unsubscribe(b1).expect("ok");
    let rep = r
        .publish("building/floor1/temp", json!(22), false, 101)
        .expect("ok");
    assert_eq!(rep.matched, 1);
    assert_eq!(
        r.unsubscribe(b1),
        Err(RouterError::UnknownSubscription(b1.get()))
    );
}

#[test]
fn content_routing_on_json_fields() {
    let mut r = router();
    for n in ["hot", "zoneb", "alerts"] {
        add(&mut r, n, 16, OverflowPolicy::DropOldest);
    }
    let hot = Predicate::gt("sensor.temp", json!(30)).and(Predicate::eq("zone", json!("A")));
    r.subscribe(
        "hot",
        "plant/+",
        SubscribeOptions::default().with_predicate(hot),
    )
    .expect("ok");
    r.subscribe(
        "zoneb",
        "plant/+",
        SubscribeOptions::default()
            .with_predicate(Predicate::one_of("zone", vec![json!("B"), json!("C")])),
    )
    .expect("ok");
    r.subscribe(
        "alerts",
        "plant/#",
        SubscribeOptions::default()
            .with_predicate(Predicate::starts_with("msg", "ERR").or(Predicate::exists("fatal"))),
    )
    .expect("ok");
    let docs: [Value; 4] = [
        json!({"sensor": {"temp": 35}, "zone": "A"}),
        json!({"sensor": {"temp": 20}, "zone": "B"}),
        json!({"msg": "ERR disk", "zone": "A"}),
        json!({"fatal": null}),
    ];
    for d in docs {
        r.publish("plant/line1", d, false, 0).expect("ok");
    }
    assert_eq!(r.pending("hot"), Ok(1));
    assert_eq!(r.pending("zoneb"), Ok(1));
    assert_eq!(r.pending("alerts"), Ok(2));
    assert_eq!(r.metrics().predicate_filtered, 8);
}

#[test]
fn shared_group_balances_and_other_group_gets_its_own_copy() {
    let mut r = router();
    for n in ["w1", "w2", "audit"] {
        add(&mut r, n, 64, OverflowPolicy::DropOldest);
    }
    for n in ["w1", "w2"] {
        r.subscribe_shared(n, "workers", "jobs/#", SubscribeOptions::default())
            .expect("ok");
    }
    r.subscribe("audit", "$share/audit/jobs/#", SubscribeOptions::default())
        .expect("ok");
    for i in 0..10 {
        r.publish("jobs/run", json!(i), false, i as u64)
            .expect("ok");
    }
    assert_eq!((r.pending("w1"), r.pending("w2")), (Ok(5), Ok(5)));
    assert_eq!(r.pending("audit"), Ok(10));
    assert_eq!(r.metrics().shared_deliveries, 20);
}

#[test]
fn overflow_policies_end_to_end() {
    let mut r = router();
    add(&mut r, "old", 3, OverflowPolicy::DropOldest);
    add(&mut r, "new", 3, OverflowPolicy::DropNewest);
    add(&mut r, "strict", 3, OverflowPolicy::Reject);
    for n in ["old", "new", "strict"] {
        sub(&mut r, n, "feed");
    }
    let mut rejected = 0;
    for i in 0..5i64 {
        let rep = r.publish("feed", Value::from(i), false, 0).expect("ok");
        rejected += rep.rejected.len();
    }
    assert_eq!(rejected, 2);
    assert_eq!(r.pending("old"), Ok(3));
    assert_eq!(r.pending("new"), Ok(3));
    assert_eq!(r.pending("strict"), Ok(3));
    let m = r.metrics();
    assert_eq!((m.dropped_oldest, m.dropped_newest, m.rejected), (2, 2, 2));
    assert_eq!(m.total_dropped(), 6);
    assert!(m.delivery_ratio() < 1.0);
}

#[test]
fn retained_flow_with_cap() {
    let cfg = RouterConfig {
        max_retained: 2,
        ..RouterConfig::default()
    };
    let mut r = Router::new(cfg).expect("config");
    add(&mut r, "late", 16, OverflowPolicy::DropOldest);
    for (t, v) in [("s/1", 1i64), ("s/2", 2), ("s/3", 3)] {
        r.publish(t, Value::from(v), true, 7).expect("ok");
    }
    assert_eq!(r.retained_count(), 2);
    sub(&mut r, "late", "s/#");
    let got = r.drain("late", 10).expect("ok");
    assert_eq!(got.len(), 2);
    assert!(got.iter().all(|d| d.retained));
    assert_eq!(got[0].message.topic, "s/2");
    assert_eq!(got[1].message.topic, "s/3");
    r.publish("s/2", Value::Null, true, 8).expect("ok");
    assert_eq!(r.retained_count(), 1);
}

#[test]
fn bounded_resources_return_errors_not_panics() {
    let cfg = RouterConfig {
        max_subscribers: 1,
        max_subscriptions: 1,
        max_payload_bytes: 64,
        ..RouterConfig::default()
    };
    let mut r = Router::new(cfg).expect("config");
    add(&mut r, "a", 4, OverflowPolicy::Reject);
    assert!(r.register("b", QueueConfig::default()).is_err());
    sub(&mut r, "a", "x");
    assert!(r.subscribe("a", "y", SubscribeOptions::default()).is_err());
    assert!(r.publish("x", json!("z".repeat(500)), false, 0).is_err());
    assert!(r.publish("x/+", json!(1), false, 0).is_err());
    assert!(Router::new(RouterConfig {
        max_subscribers: 0,
        ..RouterConfig::default()
    })
    .is_err());
    assert_eq!(r.metrics().publish_errors, 2);
}
