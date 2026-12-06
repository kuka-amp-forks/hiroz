//! Several contexts, one per ROS domain, on one Zenoh session.

use std::{sync::Arc, time::Duration};

use hiroz::{
    Builder, TypeHash,
    context::{ZContext, ZContextBuilder},
    entity::{EndpointKind, endpoint_gid},
    ros_msg::MessageTypeInfo,
};
use serde::{Deserialize, Serialize};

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

/// Domains 1 and 2 on one session that talks to no one else.
fn two_domains() -> (ZContext, ZContext) {
    let mut config = zenoh::Config::default();
    config.insert_json5("mode", "\"peer\"").unwrap();
    config.insert_json5("listen/endpoints", "[]").unwrap();
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .unwrap();
    let one = ZContextBuilder::default()
        .with_domain_id(1)
        .with_zenoh_config(config)
        .build()
        .unwrap();
    let two = ZContextBuilder::default()
        .with_domain_id(2)
        .with_session_of(&one)
        .build()
        .unwrap();
    (one, two)
}

#[test]
fn contexts_share_the_session_and_give_distinct_gids() {
    let (one, two) = two_domains();
    assert!(Arc::ptr_eq(one.session(), two.session()));
    assert_eq!((one.domain_id(), two.domain_id()), (1, 2));

    let node_one = one
        .create_node("node")
        .without_parameters()
        .build()
        .unwrap();
    let node_two = two
        .create_node("node")
        .without_parameters()
        .build()
        .unwrap();
    let pub_one = node_one.create_pub::<Count>("/count").build().unwrap();
    let pub_two = node_two.create_pub::<Count>("/count").build().unwrap();

    assert_ne!(
        endpoint_gid(pub_one.entity()).unwrap(),
        endpoint_gid(pub_two.entity()).unwrap()
    );
}

#[test]
fn a_subscriber_hears_only_its_own_domain() {
    let (one, two) = two_domains();
    let node_one = one
        .create_node("node")
        .without_parameters()
        .build()
        .unwrap();
    let node_two = two
        .create_node("node")
        .without_parameters()
        .build()
        .unwrap();
    let pub_one = node_one.create_pub::<Count>("/count").build().unwrap();
    let sub_one = node_one.create_sub::<Count>("/count").build().unwrap();
    let pub_two = node_two.create_pub::<Count>("/count").build().unwrap();
    let sub_two = node_two.create_sub::<Count>("/count").build().unwrap();
    std::thread::sleep(Duration::from_millis(200));

    pub_one.publish(&Count { value: 1 }).unwrap();
    pub_two.publish(&Count { value: 2 }).unwrap();

    let wait = Duration::from_millis(500);
    assert_eq!(sub_one.recv_timeout(wait).unwrap(), Count { value: 1 });
    assert_eq!(sub_two.recv_timeout(wait).unwrap(), Count { value: 2 });
    assert!(sub_one.recv_timeout(wait).is_err());
    assert!(sub_two.recv_timeout(wait).is_err());
}

#[test]
fn each_graph_holds_only_its_own_domain() {
    let (one, two) = two_domains();
    let node_one = one
        .create_node("in_one")
        .without_parameters()
        .build()
        .unwrap();
    let node_two = two
        .create_node("in_two")
        .without_parameters()
        .build()
        .unwrap();
    let _pub_one = node_one.create_pub::<Count>("/count").build().unwrap();
    let _pub_two = node_two.create_pub::<Count>("/count").build().unwrap();
    // Long enough for this session's liveliness tokens to reach every graph
    // subscribed to them.
    std::thread::sleep(Duration::from_millis(500));

    assert_eq!(
        one.graph().get_node_names(),
        vec![("in_one".to_string(), "/".to_string())]
    );
    assert_eq!(
        two.graph().get_node_names(),
        vec![("in_two".to_string(), "/".to_string())]
    );
    assert_eq!(one.graph().count(EndpointKind::Publisher, "/count"), 1);
    assert_eq!(two.graph().count(EndpointKind::Publisher, "/count"), 1);
}

#[test]
fn a_shared_session_rejects_zenoh_settings() {
    let (one, _two) = two_domains();
    let err = ZContextBuilder::default()
        .with_domain_id(3)
        .with_session_of(&one)
        .with_mode("client")
        .build()
        .expect_err("a setting for a session that is already open must not be ignored");
    assert!(err.to_string().contains("with_session_of"));
}
