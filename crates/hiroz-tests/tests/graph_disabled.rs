//! A context built with `without_graph()` discovers no remote entity but still
//! carries traffic.
//!
//! Context A listens with `without_graph()`; context C shares A's session with
//! the default graph, so it sees exactly what A's session receives. B connects
//! to A and declares a node and a publisher. C's graph must see B's publisher
//! (the positive control), A's must not, and a subscriber on A must still get
//! B's messages.

use std::time::{Duration, Instant};

use hiroz::{
    Builder, TypeHash,
    context::{ZContext, ZContextBuilder},
    entity::EndpointKind,
    ros_msg::MessageTypeInfo,
};
use serde::{Deserialize, Serialize};

const TOPIC: &str = "/chatter";
const DEADLINE: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Count {
    value: u64,
}

impl MessageTypeInfo for Count {
    fn type_name() -> &'static str {
        "test_msgs::msg::dds_::Count_"
    }

    fn type_hash() -> TypeHash {
        TypeHash::zero()
    }
}

impl hiroz::ros_msg::WithTypeInfo for Count {}

impl hiroz::msg::ZMessage for Count {
    type Serdes = hiroz::msg::SerdeCdrSerdes<Count>;
}

/// Offline peer config: no scouting, so only the endpoints given here connect.
fn offline_config(key: &str, endpoint: &str) -> zenoh::Config {
    let mut config = zenoh::Config::default();
    config.insert_json5("mode", "\"peer\"").unwrap();
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .unwrap();
    config
        .insert_json5("scouting/gossip/enabled", "false")
        .unwrap();
    config.insert_json5("listen/endpoints", "[]").unwrap();
    config
        .insert_json5(key, &format!("[\"{endpoint}\"]"))
        .unwrap();
    config
}

fn free_loopback_endpoint() -> String {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    format!("tcp/127.0.0.1:{port}")
}

fn publisher_count(ctx: &ZContext) -> usize {
    ctx.graph().count(EndpointKind::Publisher, TOPIC)
}

#[test]
fn context_without_graph_sees_no_remote_entity_but_receives_data() {
    let endpoint = free_loopback_endpoint();
    let a = ZContextBuilder::default()
        .with_domain_id(0)
        .with_zenoh_config(offline_config("listen/endpoints", &endpoint))
        .without_graph()
        .build()
        .unwrap();
    let c = ZContextBuilder::default()
        .with_domain_id(0)
        .with_session_of(&a)
        .build()
        .unwrap();

    let node_a = a
        .create_node("listener")
        .without_parameters()
        .build()
        .unwrap();
    let sub = node_a.create_sub::<Count>(TOPIC).build().unwrap();

    let b = ZContextBuilder::default()
        .with_domain_id(0)
        .with_zenoh_config(offline_config("connect/endpoints", &endpoint))
        .build()
        .unwrap();
    let node_b = b
        .create_node("talker")
        .without_parameters()
        .build()
        .unwrap();
    let publisher = node_b.create_pub::<Count>(TOPIC).build().unwrap();

    let start = Instant::now();
    while publisher_count(&c) != 1 && start.elapsed() < DEADLINE {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        publisher_count(&c),
        1,
        "control failed: C shares A's session but never saw B's publisher, so \
         A seeing none would not show that its graph is off"
    );

    assert_eq!(publisher_count(&a), 0);
    assert_eq!(a.graph().get_node_names(), Vec::<(String, String)>::new());

    // Publish until one arrives: the route to A's subscriber may lag the
    // liveliness token C already saw.
    let start = Instant::now();
    let received = loop {
        publisher.publish(&Count { value: 7 }).unwrap();
        if let Ok(msg) = sub.recv_timeout(Duration::from_millis(100)) {
            break Some(msg);
        }
        if start.elapsed() > DEADLINE {
            break None;
        }
    };
    assert_eq!(received, Some(Count { value: 7 }));
}
