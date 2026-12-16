//! Servers that share their events over Redis, each with its own connections.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ::redis::aio::PubSubStream;
use futures_util::StreamExt as _;
use serde_json::{Value, json};

use super::{Browser, Log, SECRET, Server};
use crate::config::redis::{ConnectionConfig, Redis as Connections};
use crate::config::reverb::{App as Settings, Reverb, Scaling};
use crate::redis::RedisManager;
use crate::reverb::scaling::Redis;

/// The server for tests marked `#[ignore]`, such as `redis://127.0.0.1:6379`. They only publish on channels of
/// their own.
fn redis() -> String {
    std::env::var("LARAVEL_TEST_REDIS_URL").expect("LARAVEL_TEST_REDIS_URL points to a disposable Redis server")
}

/// A scaling channel no other test uses.
fn channel() -> String {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let nanos = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap().as_nanos();

    format!("laravel-test:reverb:{nanos}:{}", NEXT.fetch_add(1, Ordering::Relaxed))
}

fn scaling(url: &str, channel: &str) -> Redis {
    let mut connections = Connections::default();
    connections.add_connection("default", ConnectionConfig::new(url));
    let scaling = Scaling {
        connection: "default".into(),
        channel: channel.into(),
    };

    Redis::new(&RedisManager::new(&connections), &connections, &scaling).unwrap()
}

impl Server {
    /// A server that's subscribed to `channel` on the Redis server at `url`.
    async fn node(url: &str, channel: &str) -> Self {
        let server = Self::scaled(|_| {}, Some(scaling(url, channel))).await;
        server.subscribed(true).await;

        server
    }

    /// Waits until the server is subscribed to its scaling channel, or until it isn't.
    async fn subscribed(&self, subscribed: bool) {
        let mut connected = self.log.metrics.as_ref().unwrap().scaling.connected.subscribe();
        tokio::time::timeout(
            Duration::from_secs(5),
            connected.wait_for(|connected| *connected == Some(subscribed)),
        )
        .await
        .expect("the subscription changes within five seconds")
        .unwrap();
    }

    /// A browser that's subscribed to `channel`.
    async fn subscriber(&self, channel: &str, member: Option<Value>) -> Browser {
        let mut browser = self.browser().await;
        let subscribed = browser.subscribe(channel, member).await;
        assert_eq!(subscribed["event"], "pusher_internal:subscription_succeeded");

        browser
    }
}

/// Everything published on a scaling channel, as Redis delivers it.
struct Wire {
    channel: String,
    publisher: ::redis::aio::MultiplexedConnection,
    messages: PubSubStream,
}

impl Wire {
    async fn open(channel: &str) -> Self {
        let client = ::redis::Client::open(redis()).unwrap();
        let mut pubsub = client.get_async_pubsub().await.unwrap();
        pubsub.subscribe(channel).await.unwrap();

        Self {
            channel: channel.to_owned(),
            publisher: client.get_multiplexed_async_connection().await.unwrap(),
            messages: pubsub.into_on_message(),
        }
    }

    async fn publish(&mut self, message: &str) {
        let _: i64 = ::redis::cmd("PUBLISH")
            .arg(&self.channel)
            .arg(message)
            .query_async(&mut self.publisher)
            .await
            .unwrap();
    }

    async fn next(&mut self) -> String {
        tokio::time::timeout(Duration::from_secs(5), self.messages.next())
            .await
            .expect("a message within five seconds")
            .expect("an open subscription")
            .get_payload()
            .unwrap()
    }
}

/// Forwards connections to the Redis server until it drops them, as a Redis outage does.
struct Proxy {
    url: String,
    connections: Arc<Mutex<Vec<tokio::task::AbortHandle>>>,
    refusing: Arc<AtomicBool>,
    accepting: tokio::task::JoinHandle<()>,
}

impl Proxy {
    async fn start() -> Self {
        let upstream = redis().trim_start_matches("redis://").trim_end_matches('/').to_owned();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("redis://{}", listener.local_addr().unwrap());
        let connections = Arc::<Mutex<Vec<tokio::task::AbortHandle>>>::default();
        let refusing = Arc::new(AtomicBool::new(false));
        let (open, refused) = (Arc::clone(&connections), Arc::clone(&refusing));
        let accepting = tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                if refused.load(Ordering::SeqCst) {
                    continue;
                }
                let upstream = upstream.clone();
                let forwarding = tokio::spawn(async move {
                    let mut redis = tokio::net::TcpStream::connect(upstream).await.unwrap();
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut redis).await;
                });
                open.lock().unwrap().push(forwarding.abort_handle());
            }
        });

        Self {
            url,
            connections,
            refusing,
            accepting,
        }
    }

    fn drop_connections(&self, refuse: bool) {
        self.refusing.store(refuse, Ordering::SeqCst);
        for connection in self.connections.lock().unwrap().drain(..) {
            connection.abort();
        }
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.accepting.abort();
        self.drop_connections(true);
    }
}

fn event(name: &str, channel: &str) -> Value {
    json!({ "name": name, "channel": channel, "data": "{}" })
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn an_event_published_on_one_server_reaches_every_servers_subscribers_once() {
    let channel = channel();
    let (first, second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );
    let mut near = first.subscriber("orders", None).await;
    let mut far = second.subscriber("orders", None).await;
    far.subscribe("news", None).await;

    let (status, _) = first
        .publish(json!({ "name": "OrderShipped", "channels": ["orders", "news"], "data": "{\"id\":1}" }))
        .await;
    assert_eq!(status, 200);
    first
        .request(
            "POST",
            "/apps/app/batch_events",
            Some(json!({ "batch": [event("OrderPaid", "orders"), event("Last", "orders")] })),
        )
        .await;

    let shipped = near.receive().await;
    assert_eq!(
        (&shipped["event"], &shipped["channel"], &shipped["data"]),
        (&json!("OrderShipped"), &json!("orders"), &json!({ "id": 1 }))
    );
    assert_eq!(near.receive().await["event"], "OrderPaid");
    assert_eq!(near.receive().await["event"], "Last");
    // The other server's subscriber receives each event once, on each of its channels, in the order published...
    let received = [far.receive().await, far.receive().await];
    assert_eq!(
        received.each_ref().map(|event| &event["event"]),
        ["OrderShipped", "OrderShipped"]
    );
    assert_eq!(received.each_ref().map(|event| &event["channel"]), ["orders", "news"]);
    assert_eq!(far.receive().await["event"], "OrderPaid");
    assert_eq!(far.receive().await["event"], "Last");
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_servers_events_reach_the_other_servers_in_the_order_it_published_them() {
    let channel = channel();
    let (first, second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );
    let mut far = second.subscriber("orders", None).await;

    for number in 0..200 {
        first.publish(event(&format!("Order{number}"), "orders")).await;
    }

    for number in 0..200 {
        assert_eq!(far.receive().await["event"], format!("Order{number}"));
    }
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn an_event_skips_its_sender_on_another_server() {
    let channel = channel();
    let (first, second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );
    let mut near = first.subscriber("orders", None).await;
    let mut sender = second.subscriber("orders", None).await;

    let mut skipping = event("OrderShipped", "orders");
    skipping["socket_id"] = json!(sender.id);
    first.publish(skipping).await;
    first.publish(event("Last", "orders")).await;

    assert_eq!(near.receive().await["event"], "OrderShipped");
    assert_eq!(near.receive().await["event"], "Last");
    assert_eq!(sender.receive().await["event"], "Last");
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn presence_members_and_whispers_reach_the_other_servers() {
    let channel = channel();
    let (first, second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );
    let mut far = second.subscriber("presence-room", Some(json!({ "user_id": 1 }))).await;
    let mut near = first
        .subscriber(
            "presence-room",
            Some(json!({ "user_id": 2, "user_info": { "name": "Taylor" } })),
        )
        .await;

    let added = far.receive().await;
    assert_eq!(
        (&added["event"], &added["channel"], &added["data"]),
        (
            &json!("pusher_internal:member_added"),
            &json!("presence-room"),
            &json!({ "user_id": 2, "user_info": { "name": "Taylor" } })
        )
    );

    near.send(json!({ "event": "client-typing", "channel": "presence-room", "data": { "draft": true } }))
        .await;
    assert_eq!(
        far.receive().await,
        json!({ "event": "client-typing", "channel": "presence-room", "data": { "draft": true }, "user_id": 2 })
    );
    // The member who joined and whispered receives neither message back. They may still learn of the other
    // server's member, who joined before they subscribed...
    second.publish(event("Last", "presence-room")).await;
    loop {
        let message = near.receive().await;
        if message["event"] == "Last" {
            break;
        }
        assert_eq!(
            (&message["event"], &message["data"]),
            (&json!("pusher_internal:member_added"), &json!({ "user_id": 1 }))
        );
    }
    assert_eq!(far.receive().await["event"], "Last");

    near.socket.close(None).await.unwrap();
    let removed = far.receive().await;
    assert_eq!(
        (&removed["event"], &removed["data"]),
        (&json!("pusher_internal:member_removed"), &json!({ "user_id": 2 }))
    );
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn terminating_a_user_closes_their_connections_on_every_server() {
    let channel = channel();
    let (first, second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );
    let member = Some(json!({ "user_id": 7 }));
    let mut near = first.subscriber("presence-room", member.clone()).await;
    let mut far = second.subscriber("presence-room", member).await;
    let mut other = second.subscriber("presence-room", Some(json!({ "user_id": 8 }))).await;

    let (status, _) = first
        .request("POST", "/apps/app/users/7/terminate_connections", None)
        .await;
    assert_eq!(status, 200);

    near.closed().await;
    far.closed().await;
    second.publish(event("Last", "presence-room")).await;
    loop {
        let message = other.receive().await;
        if message["event"] == "Last" {
            break;
        }
        assert!(
            message["event"]
                .as_str()
                .unwrap()
                .starts_with("pusher_internal:member_"),
            "{message}"
        );
    }
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn publishes_plain_json_that_names_the_application_without_its_secret() {
    let channel = channel();
    let mut wire = Wire::open(&channel).await;
    let server = Server::node(&redis(), &channel).await;
    let mut browser = server.subscriber("private-chat", None).await;

    server
        .publish(json!({
            "name": "OrderShipped",
            "channels": ["orders", "news"],
            "data": "{\"id\":1}",
            "socket_id": "1.2",
        }))
        .await;
    server.publish(event("OrderPaid", "orders")).await;
    browser
        .send(json!({ "event": "client-typing", "channel": "private-chat", "data": { "draft": true } }))
        .await;
    let published = [wire.next().await, wire.next().await, wire.next().await];
    server
        .request("POST", "/apps/app/users/7/terminate_connections", None)
        .await;
    let terminated = wire.next().await;

    assert_eq!(
        published[0],
        r#"{"type":"message","app_id":"app","payload":{"event":"OrderShipped","data":"{\"id\":1}","channels":["orders","news"]},"socket_id":"1.2"}"#
    );
    assert_eq!(
        published[1],
        r#"{"type":"message","app_id":"app","payload":{"event":"OrderPaid","data":"{}","channel":"orders"}}"#
    );
    assert_eq!(
        published[2],
        format!(
            r#"{{"type":"message","app_id":"app","payload":{{"event":"client-typing","channel":"private-chat","data":{{"draft":true}}}},"socket_id":"{}"}}"#,
            browser.id
        )
    );
    assert_eq!(
        terminated,
        r#"{"type":"terminate","app_id":"app","payload":{"user_id":"7"}}"#
    );
    for message in published.iter().chain([&terminated]) {
        assert!(!message.contains(SECRET), "{message}");
    }
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn drops_messages_it_cant_use_and_counts_them() {
    let (lines, _guard) = super::Lines::capture();
    let channel = channel();
    let mut wire = Wire::open(&channel).await;
    let server = Server::node(&redis(), &channel).await;
    let mut browser = server.subscriber("orders", None).await;

    let payload = r#"{"event":"OrderShipped","data":"{\"planted\":1}","channel":"orders"}"#;
    wire.publish("not json").await;
    wire.publish(r#"{"type":"resize","app_id":"app","payload":{}}"#).await;
    wire.publish(r#"{"type":"message","app_id":"app","payload":{"data":"{}","channel":"orders"}}"#)
        .await;
    wire.publish(&format!(
        r#"{{"type":"message","app_id":"other-app","payload":{payload}}}"#
    ))
    .await;
    wire.publish(&format!(r#"{{"type":"message","app_id":"app","payload":{payload}}}"#))
        .await;

    let shipped = browser.receive().await;
    assert_eq!(
        (&shipped["event"], &shipped["data"]),
        (&json!("OrderShipped"), &json!({ "planted": 1 }))
    );
    let (_, metrics) = server.metrics().await;
    assert!(
        metrics.ends_with(
            "\
# HELP reverb_scaling_connected Whether the server is subscribed to the scaling channel.
# TYPE reverb_scaling_connected gauge
reverb_scaling_connected 1
# HELP reverb_scaling_published_total The messages the server has published on the scaling channel.
# TYPE reverb_scaling_published_total counter
reverb_scaling_published_total 0
# HELP reverb_scaling_publish_failures_total The messages the server couldn't publish, which reached its own connections only.
# TYPE reverb_scaling_publish_failures_total counter
reverb_scaling_publish_failures_total 0
# HELP reverb_scaling_received_total The messages the server has received on the scaling channel.
# TYPE reverb_scaling_received_total counter
reverb_scaling_received_total 5
# HELP reverb_scaling_dropped_total The received messages the server ignored, by the reason it ignored them.
# TYPE reverb_scaling_dropped_total counter
reverb_scaling_dropped_total{reason=\"invalid\"} 3
reverb_scaling_dropped_total{reason=\"unknown_app\"} 1
# HELP reverb_scaling_reconnects_total The times the server has subscribed to the scaling channel again after losing its subscription.
# TYPE reverb_scaling_reconnects_total counter
reverb_scaling_reconnects_total 0
"
        ),
        "{metrics}"
    );
    let dropped = lines.logged("Scaling message dropped");
    assert_eq!(
        dropped.iter().map(|line| &line["fields"]["reason"]).collect::<Vec<_>>(),
        ["invalid", "invalid", "invalid", "unknown_app"]
    );
    for planted in ["planted", "other-app", "not json"] {
        assert!(!lines.text().contains(planted), "`{planted}` is logged");
    }
}

#[tokio::test]
async fn a_server_that_cant_reach_redis_delivers_to_its_own_connections() {
    let server = Server::scaled(|_| {}, Some(scaling("redis://127.0.0.1:1", "reverb"))).await;
    let mut first = server.subscriber("presence-room", Some(json!({ "user_id": 1 }))).await;
    let mut second = server.subscriber("presence-room", Some(json!({ "user_id": 2 }))).await;

    assert_eq!(first.receive().await["event"], "pusher_internal:member_added");
    second
        .send(json!({ "event": "client-typing", "channel": "presence-room", "data": {} }))
        .await;
    assert_eq!(first.receive().await["event"], "client-typing");
    server.publish(event("Last", "presence-room")).await;
    assert_eq!(first.receive().await["event"], "Last");
    assert_eq!(second.receive().await["event"], "Last");

    let (_, metrics) = server.metrics().await;
    assert!(metrics.contains("\nreverb_scaling_connected 0\n"), "{metrics}");
    assert!(
        metrics.contains("\nreverb_scaling_publish_failures_total 4\n"),
        "{metrics}"
    );

    server
        .request("POST", "/apps/app/users/2/terminate_connections", None)
        .await;
    second.closed().await;
}

#[tokio::test]
async fn a_server_that_cant_reach_redis_still_stops_without_waiting() {
    let settings = Reverb {
        apps: vec![Settings::new("app", "key", SECRET)],
        ..Reverb::default()
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let stopped = async {
            let _ = stopped.await;
        };
        let scaling = Some(scaling("redis://127.0.0.1:1", "reverb"));

        crate::reverb::serve(listener, &settings, None, None, scaling, Log::default(), stopped).await
    });

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .expect("the server stops within two seconds")
        .unwrap()
        .unwrap();
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_server_that_loses_redis_delivers_to_its_own_connections_until_it_subscribes_again() {
    let (lines, _guard) = super::Lines::capture();
    let channel = channel();
    let proxy = Proxy::start().await;
    let cut_off = Server::node(&proxy.url, &channel).await;
    let other = Server::node(&redis(), &channel).await;
    let mut near = cut_off.subscriber("orders", None).await;
    let mut far = other.subscriber("orders", None).await;

    proxy.drop_connections(true);
    cut_off.subscribed(false).await;
    cut_off.publish(event("DuringTheOutage", "orders")).await;
    assert_eq!(near.receive().await["event"], "DuringTheOutage");

    proxy.drop_connections(false);
    cut_off.subscribed(true).await;
    other.publish(event("FromTheOther", "orders")).await;
    assert_eq!(near.receive().await["event"], "FromTheOther");
    assert_eq!(far.receive().await["event"], "FromTheOther");
    cut_off.publish(event("Restored", "orders")).await;
    assert_eq!(near.receive().await["event"], "Restored");
    assert_eq!(far.receive().await["event"], "Restored");

    let (_, metrics) = cut_off.metrics().await;
    assert!(metrics.contains("\nreverb_scaling_reconnects_total 1\n"), "{metrics}");
    assert!(
        metrics.contains("\nreverb_scaling_publish_failures_total 1\n"),
        "{metrics}"
    );
    assert!(metrics.contains("\nreverb_scaling_published_total 1\n"), "{metrics}");
    assert_eq!(
        lines
            .logged("Reverb lost its subscription to the scaling channel, so it's subscribing again")
            .len(),
        1
    );
    assert_eq!(
        lines
            .logged("Reverb can't publish to the other servers, so events reach this server's connections only")
            .len(),
        1
    );
    assert_eq!(lines.logged("Reverb is publishing to the other servers again").len(), 1);
}
