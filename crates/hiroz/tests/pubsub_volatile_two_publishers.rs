//! Two publishers in one session on one volatile topic must deliver every message.

mod common;

use std::{
    sync::{Arc, Barrier, Mutex},
    thread,
    time::{Duration, Instant},
};

use common::TestRouter;
use hiroz::{
    Builder,
    context::{ZContext, ZContextBuilder},
    qos::{QosDurability, QosHistory, QosProfile, QosReliability},
};
use hiroz_msgs::std_msgs::String as RosString;

const PUBLISHERS: usize = 2;
const PER_PUBLISHER: usize = 20_000;
const TOPIC: &str = "/volatile_two_publishers";

fn context(router: &TestRouter) -> ZContext {
    ZContextBuilder::default()
        .disable_multicast_scouting()
        .with_connect_endpoints([router.endpoint()])
        .build()
        .expect("context")
}

#[test]
fn volatile_subscriber_delivers_every_message_from_two_publishers_in_one_session() {
    let router = TestRouter::new();
    let pub_ctx = context(&router);
    let sub_ctx = context(&router);
    let sub_node = sub_ctx.create_node("volatile_sub").build().expect("node");

    let qos = QosProfile {
        durability: QosDurability::Volatile,
        reliability: QosReliability::Reliable,
        history: QosHistory::KeepAll,
        ..Default::default()
    };

    let delivered = Arc::new(Mutex::new(Vec::new()));
    let delivered_in_callback = delivered.clone();
    let _sub = sub_node
        .create_sub::<RosString>(TOPIC)
        .with_qos(qos)
        .build_with_callback(move |msg: RosString| {
            delivered_in_callback.lock().unwrap().push(msg.data);
        })
        .expect("subscriber");

    // One node per publisher, both in the publishing context's one session,
    // so the samples carry the same Zenoh timestamp id.
    let pub_nodes: Vec<_> = (0..PUBLISHERS)
        .map(|p| {
            pub_ctx
                .create_node(format!("volatile_pub_{p}"))
                .build()
                .expect("node")
        })
        .collect();
    let publishers: Vec<_> = pub_nodes
        .iter()
        .map(|node| {
            node.create_pub::<RosString>(TOPIC)
                .with_qos(qos)
                .build()
                .expect("publisher")
        })
        .collect();
    thread::sleep(Duration::from_secs(2));

    let start = Arc::new(Barrier::new(PUBLISHERS));
    let threads: Vec<_> = publishers
        .into_iter()
        .enumerate()
        .map(|(p, publisher)| {
            let start = start.clone();
            thread::spawn(move || {
                start.wait();
                for i in 0..PER_PUBLISHER {
                    let msg = RosString {
                        data: format!("{p}-{i}"),
                    };
                    publisher.publish(&msg).expect("publish");
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }

    let sent = PUBLISHERS * PER_PUBLISHER;
    let deadline = Instant::now() + Duration::from_secs(30);
    while delivered.lock().unwrap().len() < sent && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    thread::sleep(Duration::from_millis(500));

    let mut delivered = delivered.lock().unwrap().clone();
    let count = delivered.len();
    delivered.sort_unstable();
    let mut expected: Vec<String> = (0..PUBLISHERS)
        .flat_map(|p| (0..PER_PUBLISHER).map(move |i| format!("{p}-{i}")))
        .collect();
    expected.sort_unstable();
    assert!(
        delivered == expected,
        "delivered {count} of {sent} messages"
    );
}
