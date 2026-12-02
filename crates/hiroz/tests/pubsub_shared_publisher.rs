//! A publisher shared between threads must deliver every message.

mod common;

use std::{
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use common::TestRouter;
use hiroz::{
    Builder,
    attachment::Attachment,
    context::{ZContext, ZContextBuilder},
    qos::{QosDurability, QosHistory, QosProfile, QosReliability},
};
use hiroz_msgs::std_msgs::String as RosString;
use zenoh::{Wait, time::Timestamp};

const THREADS: usize = 4;
const PER_THREAD: usize = 20_000;

fn context(router: &TestRouter) -> ZContext {
    ZContextBuilder::default()
        .disable_multicast_scouting()
        .with_connect_endpoints([router.endpoint()])
        .build()
        .expect("context")
}

struct Outcome {
    sent: usize,
    /// Samples the subscribing session received, seen by a plain subscriber.
    arrived: usize,
    /// Arrived samples whose Zenoh timestamp is not newer than one before them.
    out_of_order: usize,
    /// Arrived sequence numbers, sorted.
    sequence_numbers: Vec<i64>,
    /// Messages the hiroz subscriber delivered.
    delivered: usize,
}

/// Publishes from `THREADS` threads through one publisher, to a subscriber in
/// another session behind a router. With `use_async`, the threads are the
/// workers of a Tokio runtime and call `async_publish`.
fn run(topic: &str, use_async: bool) -> Outcome {
    let router = TestRouter::new();
    let pub_ctx = context(&router);
    let sub_ctx = context(&router);
    let pub_node = pub_ctx.create_node("shared_pub").build().expect("node");
    let sub_node = sub_ctx.create_node("shared_sub").build().expect("node");

    // Volatile, so the samples carry no Zenoh sequence number. Reliable and
    // KeepAll, so the publisher blocks when the transport is full.
    let qos = QosProfile {
        durability: QosDurability::Volatile,
        reliability: QosReliability::Reliable,
        history: QosHistory::KeepAll,
        ..Default::default()
    };

    let delivered = Arc::new(AtomicUsize::new(0));
    let delivered_in_callback = delivered.clone();
    let _sub = sub_node
        .create_sub::<RosString>(topic)
        .with_qos(qos)
        .build_with_callback(move |_msg: RosString| {
            delivered_in_callback.fetch_add(1, Ordering::SeqCst);
        })
        .expect("subscriber");

    let arrivals: Arc<Mutex<Vec<(Timestamp, i64)>>> = Arc::new(Mutex::new(Vec::new()));
    let arrivals_in_callback = arrivals.clone();
    let name = topic.trim_start_matches('/').to_string();
    let _plain = sub_ctx
        .session()
        .declare_subscriber("**")
        .callback(move |sample| {
            if !sample.key_expr().as_str().contains(&name) {
                return;
            }
            let timestamp = *sample.timestamp().expect("timestamp");
            let sn = sample
                .attachment()
                .and_then(|att| Attachment::try_from(att).ok())
                .expect("attachment")
                .sequence_number;
            arrivals_in_callback.lock().unwrap().push((timestamp, sn));
        })
        .wait()
        .expect("plain subscriber");

    let publisher = Arc::new(
        pub_node
            .create_pub::<RosString>(topic)
            .with_qos(qos)
            .build()
            .expect("publisher"),
    );
    thread::sleep(Duration::from_secs(2));

    let sent = THREADS * PER_THREAD;
    if use_async {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(THREADS)
            .build()
            .expect("runtime");
        let start = Arc::new(tokio::sync::Barrier::new(THREADS));
        let tasks: Vec<_> = (0..THREADS)
            .map(|t| {
                let publisher = publisher.clone();
                let start = start.clone();
                runtime.spawn(async move {
                    start.wait().await;
                    for i in 0..PER_THREAD {
                        let msg = RosString {
                            data: format!("{t}-{i}"),
                        };
                        publisher.async_publish(&msg).await.expect("publish");
                    }
                })
            })
            .collect();
        for task in tasks {
            runtime.block_on(task).unwrap();
        }
    } else {
        let start = Arc::new(Barrier::new(THREADS));
        let threads: Vec<_> = (0..THREADS)
            .map(|t| {
                let publisher = publisher.clone();
                let start = start.clone();
                thread::spawn(move || {
                    start.wait();
                    for i in 0..PER_THREAD {
                        let msg = RosString {
                            data: format!("{t}-{i}"),
                        };
                        publisher.publish(&msg).expect("publish");
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
    }

    let deadline = Instant::now() + Duration::from_secs(30);
    while arrivals.lock().unwrap().len() < sent && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    thread::sleep(Duration::from_millis(500));

    let arrivals = arrivals.lock().unwrap();
    let mut newest: Option<Timestamp> = None;
    let mut out_of_order = 0;
    for (timestamp, _) in arrivals.iter() {
        if newest.is_some_and(|n| *timestamp <= n) {
            out_of_order += 1;
        } else {
            newest = Some(*timestamp);
        }
    }
    let mut sequence_numbers: Vec<i64> = arrivals.iter().map(|(_, sn)| *sn).collect();
    sequence_numbers.sort_unstable();

    let outcome = Outcome {
        sent,
        arrived: arrivals.len(),
        out_of_order,
        sequence_numbers,
        delivered: delivered.load(Ordering::SeqCst),
    };
    println!(
        "async={use_async} sent={} arrived={} out_of_order={} delivered={}",
        outcome.sent, outcome.arrived, outcome.out_of_order, outcome.delivered
    );
    outcome
}

fn assert_every_message_delivered(outcome: &Outcome) {
    assert_eq!(outcome.arrived, outcome.sent, "the transport lost samples");
    let expected: Vec<i64> = (0..outcome.sent as i64).collect();
    assert_eq!(outcome.sequence_numbers, expected, "sequence numbers");
    assert_eq!(
        outcome.out_of_order, 0,
        "samples arrived with a timestamp older than one before them"
    );
    assert_eq!(
        outcome.delivered, outcome.sent,
        "the subscriber dropped messages"
    );
}

#[test]
fn shared_publisher_delivers_every_message() {
    assert_every_message_delivered(&run("/shared_publisher_order", false));
}

#[test]
fn shared_publisher_delivers_every_message_async() {
    assert_every_message_delivered(&run("/shared_publisher_order_async", true));
}
