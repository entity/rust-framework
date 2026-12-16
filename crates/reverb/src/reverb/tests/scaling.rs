//! Servers that share their events over Redis, each with its own connections.

mod drain;
mod hardening;
mod state;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ::redis::aio::PubSubStream;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures_util::StreamExt as _;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::sync::watch;
use tower::ServiceExt as _;

use super::{Browser, Log, SECRET, Server};
use crate::config::redis::{ConnectionConfig, Redis as Connections};
use crate::config::reverb::{App as Settings, ClientEvents, Reverb, Scaling};
use crate::crypt::hmac;
use crate::redis::RedisManager;
use crate::reverb::scaling::{Heartbeat, Redis};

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
    waiting(url, channel, Duration::from_secs(2))
}

/// A connection whose server waits for the cluster's answers for at most `timeout`.
fn waiting(url: &str, channel: &str, timeout: Duration) -> Redis {
    connecting(ConnectionConfig::new(url), channel, timeout)
}

fn connecting(connection: ConnectionConfig, channel: &str, timeout: Duration) -> Redis {
    let mut connections = Connections::default();
    connections.add_connection("default", connection);
    let scaling = Scaling {
        connection: "default".into(),
        channel: channel.into(),
        timeout: timeout.into(),
    };

    Redis::new(&RedisManager::new(&connections), &connections, &scaling).unwrap()
}

impl Server {
    /// A server that's subscribed to `channel` on the Redis server at `url`.
    async fn node(url: &str, channel: &str) -> Self {
        let server = Self::scaled(|_| {}, Some(scaling(url, channel))).await;
        server.sharing(true).await;

        server
    }

    /// Waits until the server shares its state with the cluster, which it does once it's subscribed and has
    /// reached Redis, or until it doesn't.
    async fn sharing(&self, sharing: bool) {
        let mut shared = self.log.metrics.as_ref().unwrap().scaling.sharing.subscribe();
        tokio::time::timeout(
            Duration::from_secs(5),
            shared.wait_for(|shared| *shared == Some(sharing)),
        )
        .await
        .expect("the server starts or stops sharing within five seconds")
        .unwrap();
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

    /// The response to a signed `GET` request with the query `params`.
    async fn get(&self, path: &str, params: &[(&str, &str)]) -> (StatusCode, Value) {
        let now = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap().as_secs();
        let mut query = BTreeMap::from([
            ("auth_key".to_owned(), "key".to_owned()),
            ("auth_timestamp".to_owned(), now.to_string()),
            ("auth_version".to_owned(), "1.0".to_owned()),
        ]);
        query.extend(
            params
                .iter()
                .map(|(name, value)| ((*name).to_owned(), (*value).to_owned())),
        );
        let canonical = query
            .iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect::<Vec<_>>()
            .join("&");
        query.insert(
            "auth_signature".into(),
            hmac::sign(SECRET.as_bytes(), [format!("GET\n{path}\n{canonical}")]),
        );
        let query = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(&query)
            .finish();
        let request = Request::get(format!("{path}?{query}")).body(Body::empty()).unwrap();
        let response = self.router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();

        (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
    }

    /// The value of the server's metric `name`, or of its application's.
    async fn metric(&self, name: &str) -> u64 {
        let (_, metrics) = self.metrics().await;
        let labelled = format!("{name}{{app=\"app\"}}");
        let line = metrics
            .lines()
            .find(|line| [Some(name), Some(labelled.as_str())].contains(&line.split(' ').next()))
            .unwrap_or_else(|| panic!("`{name}` isn't in {metrics}"));

        line.rsplit(' ').next().unwrap().parse().unwrap()
    }

    /// Waits until the server's metric `name` is `value`, which a task of the server may still be about to count.
    async fn metric_reaches(&self, name: &str, value: u64) {
        let reached = async {
            while self.metric(name).await != value {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        if tokio::time::timeout(Duration::from_secs(5), reached).await.is_err() {
            panic!("`{name}` is {}, not {value}", self.metric(name).await);
        }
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

/// Forwards connections to the Redis server until it drops them, as a Redis outage does, or
/// stops forwarding them without closing them, as a network that silently drops packets does.
struct Proxy {
    url: String,
    connections: Arc<Mutex<Vec<Forwarded>>>,
    refusing: Arc<AtomicBool>,
    /// How many times a connection has sent Redis a `PING`.
    pings: watch::Sender<usize>,
    /// Whether the connections that publish no longer hear what Redis answers.
    deaf: Arc<AtomicBool>,
    accepting: tokio::task::JoinHandle<()>,
}

struct Forwarded {
    forwarding: tokio::task::AbortHandle,
    /// Becomes `true` once the connection forwards nothing more, and stays open.
    silenced: watch::Sender<bool>,
}

impl Proxy {
    async fn start() -> Self {
        let upstream = redis().trim_start_matches("redis://").trim_end_matches('/').to_owned();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("redis://{}", listener.local_addr().unwrap());
        let connections = Arc::<Mutex<Vec<Forwarded>>>::default();
        let refusing = Arc::new(AtomicBool::new(false));
        let pings = watch::Sender::new(0);
        let deaf = Arc::new(AtomicBool::new(false));
        let (open, refused, pinged, deafened) = (
            Arc::clone(&connections),
            Arc::clone(&refusing),
            pings.clone(),
            Arc::clone(&deaf),
        );
        let accepting = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                if refused.load(Ordering::SeqCst) {
                    continue;
                }
                let silenced = watch::Sender::new(false);
                let forwarding = tokio::spawn(forward(
                    client,
                    upstream.clone(),
                    pinged.clone(),
                    Arc::clone(&deafened),
                    silenced.subscribe(),
                ));
                open.lock().unwrap().push(Forwarded {
                    forwarding: forwarding.abort_handle(),
                    silenced,
                });
            }
        });

        Self {
            url,
            connections,
            refusing,
            pings,
            deaf,
            accepting,
        }
    }

    fn drop_connections(&self, refuse: bool) {
        self.refusing.store(refuse, Ordering::SeqCst);
        for connection in self.connections.lock().unwrap().drain(..) {
            connection.forwarding.abort();
        }
    }

    /// Stops forwarding on the open connections, which stay open, and refuses new ones.
    fn silence_connections(&self) {
        self.refusing.store(true, Ordering::SeqCst);
        for connection in self.connections.lock().unwrap().iter() {
            connection.silenced.send_replace(true);
        }
    }

    /// Keeps forwarding what the connections publish, and no longer what Redis answers them, as a network does
    /// that loses the answers.
    fn lose_answers_to_publishers(&self) {
        self.deaf.store(true, Ordering::SeqCst);
    }

    /// Waits until the connections have sent Redis `pings` more pings.
    async fn pinged(&self, pings: usize) {
        let mut sent = self.pings.subscribe();
        let wanted = *sent.borrow() + pings;
        tokio::time::timeout(Duration::from_secs(5), sent.wait_for(|sent| *sent >= wanted))
            .await
            .expect("the pings within five seconds")
            .unwrap();
    }
}

async fn forward(
    client: tokio::net::TcpStream,
    upstream: String,
    pings: watch::Sender<usize>,
    deaf: Arc<AtomicBool>,
    mut silenced: watch::Receiver<bool>,
) {
    let redis = tokio::net::TcpStream::connect(upstream).await.unwrap();
    let ((mut from_client, mut to_client), (mut from_redis, mut to_redis)) = (client.into_split(), redis.into_split());
    let publishes = AtomicBool::new(false);
    let commands = async {
        let mut buffer = [0; 4096];
        while let Ok(read @ 1..) = from_client.read(&mut buffer).await {
            if buffer[..read].windows(7).any(|bytes| bytes == b"PUBLISH") {
                publishes.store(true, Ordering::SeqCst);
            }
            if buffer[..read]
                .windows(4)
                .any(|bytes| bytes.eq_ignore_ascii_case(b"PING"))
            {
                pings.send_modify(|pings| *pings += 1);
            }
            if to_redis.write_all(&buffer[..read]).await.is_err() {
                break;
            }
        }
    };

    let silence = async {
        let _ = silenced.wait_for(|silenced| *silenced).await;
    };

    let answers = async {
        let mut buffer = [0; 4096];
        while let Ok(read @ 1..) = from_redis.read(&mut buffer).await {
            let lost = deaf.load(Ordering::SeqCst) && publishes.load(Ordering::SeqCst);
            if !lost && to_client.write_all(&buffer[..read]).await.is_err() {
                break;
            }
        }
    };

    tokio::select! {
        () = commands => {}
        () = answers => {}
        () = silence => std::future::pending::<()>().await,
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.accepting.abort();
        self.drop_connections(true);
    }
}

/// Waits until the server has logged `message` `times` times, which a task of the server may still be about to.
async fn logged(lines: &super::Lines, message: &str, times: usize) {
    let reached = async {
        while lines.logged(message).len() != times {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    if tokio::time::timeout(Duration::from_secs(5), reached).await.is_err() {
        panic!(
            "`{message}` is logged {} times, not {times}",
            lines.logged(message).len()
        );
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
    // The other server's subscriber receives each event once, on each of its channels. A channel's events arrive in
    // the order published, and the other channel's event at any point among them...
    let mut received = Vec::new();
    for _ in 0..4 {
        let event = far.receive().await;
        received.push((event["channel"].as_str().unwrap().to_owned(), event["event"].clone()));
    }
    let on = |channel: &str| {
        let events = received.iter().filter(|(on, _)| on == channel);
        events.map(|(_, event)| event.as_str().unwrap()).collect::<Vec<_>>()
    };
    assert_eq!(on("orders"), ["OrderShipped", "OrderPaid", "Last"]);
    assert_eq!(on("news"), ["OrderShipped"]);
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

    // Every message ends with its server's number, which starts the server's socket IDs, and its place among the
    // server's messages...
    let node = browser.id.split_once('.').unwrap().0;
    let stamped = |message: &str, sequence: u64| {
        let message = message.strip_suffix('}').unwrap();

        format!(r#"{message},"node":{node},"sequence":{sequence}}}"#)
    };
    assert_eq!(
        published[0],
        stamped(
            r#"{"type":"message","app_id":"app","channels":["orders","news"],"payload":{"event":"OrderShipped","data":"{\"id\":1}"},"socket_id":"1.2"}"#,
            1
        )
    );
    assert_eq!(
        published[1],
        stamped(
            r#"{"type":"message","app_id":"app","channels":["orders"],"payload":{"event":"OrderPaid","data":"{}"}}"#,
            2
        )
    );
    assert_eq!(
        published[2],
        stamped(
            &format!(
                r#"{{"type":"whisper","app_id":"app","channel":"private-chat","payload":{{"event":"client-typing","channel":"private-chat","data":{{"draft":true}}}},"socket_id":"{}"}}"#,
                browser.id
            ),
            3
        )
    );
    // A request to close a user's connections doesn't wait its turn among the server's messages, so it has no place...
    assert_eq!(
        terminated,
        format!(r#"{{"type":"terminate","app_id":"app","payload":{{"user_id":"7"}},"node":{node}}}"#)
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

    let payload = r#"{"event":"OrderShipped","data":"{\"planted\":1}"}"#;
    wire.publish("not json").await;
    // A later release's messages and questions are ignored, and counted apart from the messages that are wrong...
    wire.publish(r#"{"type":"resize","app_id":"app","payload":{}}"#).await;
    wire.publish(r#"{"type":"metrics","app_id":"app","key":"1.1","payload":{"type":"servers","region":"eu"}}"#)
        .await;
    wire.publish(r#"{"type":"metrics_retrieved","app_id":"app","key":"nobody-asked","payload":{"connections":9}}"#)
        .await;
    // An event without a name is found out by the task that delivers its channel's events...
    wire.publish(r#"{"type":"message","app_id":"app","channels":["orders"],"payload":{"data":"{}"}}"#)
        .await;
    wire.publish(&format!(
        r#"{{"type":"message","app_id":"other-app","channels":["orders"],"payload":{payload}}}"#
    ))
    .await;
    wire.publish(&format!(
        r#"{{"type":"message","app_id":"app","channels":["orders"],"payload":{payload}}}"#
    ))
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
reverb_scaling_received_total 7
# HELP reverb_scaling_backlog The received messages that wait to be delivered to the server's connections.
# TYPE reverb_scaling_backlog gauge
reverb_scaling_backlog 0
# HELP reverb_scaling_dropped_total The received messages the server ignored, by the reason it ignored them.
# TYPE reverb_scaling_dropped_total counter
reverb_scaling_dropped_total{reason=\"invalid\"} 2
reverb_scaling_dropped_total{reason=\"unknown_app\"} 1
reverb_scaling_dropped_total{reason=\"unsupported\"} 2
reverb_scaling_dropped_total{reason=\"overloaded\"} 0
reverb_scaling_dropped_total{reason=\"duplicate\"} 0
# HELP reverb_scaling_reconnects_total The times the server has subscribed to the scaling channel again after losing its subscription.
# TYPE reverb_scaling_reconnects_total counter
reverb_scaling_reconnects_total 0
# HELP reverb_scaling_subscription_timeouts_total The times the server's subscription to the scaling channel stopped answering.
# TYPE reverb_scaling_subscription_timeouts_total counter
reverb_scaling_subscription_timeouts_total 0
# HELP reverb_scaling_questions_total The questions the HTTP API has asked the cluster about its connections and channels.
# TYPE reverb_scaling_questions_total counter
reverb_scaling_questions_total 0
# HELP reverb_scaling_partial_answers_total The questions answered without every server of the cluster.
# TYPE reverb_scaling_partial_answers_total counter
reverb_scaling_partial_answers_total 0
# HELP reverb_scaling_state_shared Whether the server shares its presence members, cache channels, and connection count with the cluster.
# TYPE reverb_scaling_state_shared gauge
reverb_scaling_state_shared 1
# HELP reverb_scaling_state_fallbacks_total The times the server stopped sharing its state with the cluster and kept its own.
# TYPE reverb_scaling_state_fallbacks_total counter
reverb_scaling_state_fallbacks_total 0
# HELP reverb_scaling_connections_elsewhere The connections the other servers of the cluster had open when they last reported them.
# TYPE reverb_scaling_connections_elsewhere gauge
reverb_scaling_connections_elsewhere 0
# HELP reverb_scaling_servers_reaped_total The stopped servers whose presence members this server removed.
# TYPE reverb_scaling_servers_reaped_total counter
reverb_scaling_servers_reaped_total 0
# HELP reverb_scaling_members_resent_total The times the server sent a presence channel's subscribers its member list again, after it dropped a member who joined or left.
# TYPE reverb_scaling_members_resent_total counter
reverb_scaling_members_resent_total 0
# HELP reverb_scaling_flushed_total The messages the server published from its queue as it stopped.
# TYPE reverb_scaling_flushed_total counter
reverb_scaling_flushed_total 0
# HELP reverb_scaling_deregistered Whether the server took itself out of the cluster as it stopped.
# TYPE reverb_scaling_deregistered gauge
reverb_scaling_deregistered 0
"
        ),
        "{metrics}"
    );
    let mut dropped: Vec<Value> = lines
        .logged("Scaling message dropped")
        .into_iter()
        .map(|line| line["fields"]["reason"].clone())
        .collect();
    dropped.sort_by_key(Value::to_string);
    assert_eq!(
        dropped,
        ["invalid", "invalid", "unknown_app", "unsupported", "unsupported"]
    );
    for planted in ["planted", "other-app", "not json", "nobody-asked"] {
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

    // The user's connections close on this server, and the application hears that the others couldn't be asked...
    let (status, _) = server
        .request("POST", "/apps/app/users/2/terminate_connections", None)
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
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

        crate::reverb::serve(
            listener,
            &settings,
            None,
            None,
            scaling,
            Log::default(),
            crate::reverb::Stop::on(stopped),
        )
        .await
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
    // The outage lasts until the server has tried to subscribe again, and has said why it couldn't...
    let refused = "Reverb couldn't subscribe to the scaling channel, so it keeps trying";
    logged(&lines, refused, 1).await;

    proxy.drop_connections(false);
    cut_off.subscribed(true).await;
    other.publish(event("FromTheOther", "orders")).await;
    assert_eq!(near.receive().await["event"], "FromTheOther");
    assert_eq!(far.receive().await["event"], "FromTheOther");
    cut_off.publish(event("Restored", "orders")).await;
    assert_eq!(near.receive().await["event"], "Restored");
    assert_eq!(far.receive().await["event"], "Restored");

    // The server's tasks count and log after they publish and deliver, so the browsers may hear of an event first...
    cut_off.metric_reaches("reverb_scaling_published_total", 1).await;
    cut_off.metric_reaches("reverb_scaling_reconnects_total", 1).await;
    cut_off.metric_reaches("reverb_scaling_publish_failures_total", 1).await;
    for message in [
        "Reverb lost its subscription to the scaling channel, so it's subscribing again",
        "Reverb can't publish to the other servers, so events reach this server's connections only",
        "Reverb is publishing to the other servers again",
        // Each outage says once why the server can't subscribe, the one that follows a lost subscription too...
        refused,
    ] {
        logged(&lines, message, 1).await;
    }
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_client_event_reaches_its_own_channel_only_whatever_it_says() {
    let channel = channel();
    let accepting = |settings: &mut Settings| settings.client_events = ClientEvents::All;
    let first = Server::scaled(accepting, Some(scaling(&redis(), &channel))).await;
    first.subscribed(true).await;
    let second = Server::node(&redis(), &channel).await;
    let mut whisperer = first.subscriber("private-orders", None).await;
    let mut far = second.subscriber("private-orders", None).await;
    far.subscribe("news", None).await;

    // A browser can't name more channels for its event, nor make the servers drop it...
    let spread = json!({ "event": "client-typing", "channel": "private-orders", "channels": ["news", "private-orders"], "data": {} });
    let broken = json!({ "event": "client-typing", "channel": "private-orders", "channels": 5, "data": {} });
    whisperer.send(spread.clone()).await;
    whisperer.send(broken.clone()).await;

    assert_eq!(far.receive().await, spread);
    assert_eq!(far.receive().await, broken);
    second.publish(event("Last", "news")).await;
    assert_eq!(far.receive().await["event"], "Last");
    assert_eq!(second.metric("reverb_client_events_total").await, 2);
    assert_eq!(
        second.metric("reverb_scaling_dropped_total{reason=\"invalid\"}").await,
        0
    );
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn an_application_event_named_as_a_client_event_is_a_published_event() {
    let channel = channel();
    let (first, second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );
    let mut sender = second.subscriber("orders", None).await;
    let mut far = second.subscriber("orders", None).await;

    let mut named = event("client-typing", "orders");
    named["socket_id"] = json!(sender.id);
    first.publish(named).await;
    first.publish(event("Last", "orders")).await;

    assert_eq!(far.receive().await["event"], "client-typing");
    assert_eq!(far.receive().await["event"], "Last");
    assert_eq!(sender.receive().await["event"], "Last");
    assert_eq!(second.metric("reverb_events_published_total").await, 2);
    assert_eq!(second.metric("reverb_client_events_total").await, 0);
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn the_http_api_reports_the_connections_and_channels_of_every_server() {
    let channel = channel();
    let (first, second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );
    let member = |id: u64| Some(json!({ "user_id": id }));
    let _near = [
        first.subscriber("orders", None).await,
        first.subscriber("presence-room", member(1)).await,
        first.subscriber("presence-room", member(2)).await,
    ];
    let mut far = second.subscriber("cache-prices", None).await;
    assert_eq!(far.receive().await["event"], "pusher:cache_miss");
    let _far = [
        second.subscriber("orders", None).await,
        second.subscriber("orders", None).await,
        // A user who is connected to both servers is one user...
        second.subscriber("presence-room", member(2)).await,
        second
            .subscriber("presence-room", Some(json!({ "user_id": "3" })))
            .await,
        second.subscriber("private-far", None).await,
    ];
    let _idle = first.browser().await;

    for server in [&first, &second] {
        assert_eq!(
            server.get("/apps/app/connections", &[]).await,
            (StatusCode::OK, json!({ "connections": 9 }))
        );
        assert_eq!(
            server
                .get("/apps/app/channels", &[("info", "user_count,subscription_count")])
                .await,
            (
                StatusCode::OK,
                json!({ "channels": {
                    "cache-prices": { "subscription_count": 1 },
                    "orders": { "subscription_count": 3 },
                    "presence-room": { "user_count": 3 },
                    "private-far": { "subscription_count": 1 },
                } })
            )
        );
        assert_eq!(
            server
                .get(
                    "/apps/app/channels",
                    &[("filter_by_prefix", "pr"), ("info", "user_count")]
                )
                .await
                .1,
            json!({ "channels": { "presence-room": { "user_count": 3 }, "private-far": {} } })
        );
        assert_eq!(
            server
                .get(
                    "/apps/app/channels/orders",
                    &[("info", "subscription_count,user_count")]
                )
                .await
                .1,
            json!({ "occupied": true, "subscription_count": 3 })
        );
        assert_eq!(
            server
                .get(
                    "/apps/app/channels/presence-room",
                    &[("info", "subscription_count,user_count")]
                )
                .await
                .1,
            json!({ "occupied": true, "user_count": 3 })
        );
        assert_eq!(
            server.get("/apps/app/channels/private-far", &[]).await.1,
            json!({ "occupied": true })
        );
        assert_eq!(
            server.get("/apps/app/channels/nobody-listens", &[]).await.1,
            json!({ "occupied": false })
        );

        let (status, mut users) = server.get("/apps/app/channels/presence-room/users", &[]).await;
        users["users"]
            .as_array_mut()
            .unwrap()
            .sort_by_key(|user| user["id"].to_string());
        assert_eq!(
            (status, users),
            (
                StatusCode::OK,
                json!({ "users": [{ "id": "3" }, { "id": 1 }, { "id": 2 }] })
            )
        );
        assert_eq!(
            server.get("/apps/app/channels/private-far/users", &[]).await.0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            server.get("/apps/app/channels/presence-nobody/users", &[]).await.0,
            StatusCode::NOT_FOUND
        );
    }

    // Publishing reports the channels of every server too, and a cache channel's event as Redis remembers it...
    let mut priced = event("Priced", "cache-prices");
    priced["info"] = json!("subscription_count");
    assert_eq!(
        first.publish(priced).await,
        (
            StatusCode::OK,
            json!({ "channels": { "cache-prices": { "subscription_count": 1 } } })
        )
    );
    assert_eq!(far.receive().await["event"], "Priced");
    let mut shipped = event("OrderShipped", "orders");
    shipped["info"] = json!("subscription_count,user_count");
    let mut joined = event("Joined", "presence-room");
    joined["info"] = json!("user_count");
    let batch = json!({ "batch": [shipped, event("OrderPaid", "nobody-listens"), joined] });
    assert_eq!(
        first.request("POST", "/apps/app/batch_events", Some(batch)).await,
        (
            StatusCode::OK,
            json!({ "batch": [{ "subscription_count": 3 }, {}, { "user_count": 3 }] })
        )
    );
    assert_eq!(
        first
            .get("/apps/app/channels/cache-prices", &[("info", "cache")])
            .await
            .1,
        json!({ "occupied": true, "cache": { "event": "Priced", "data": "{}", "channel": "cache-prices" } })
    );

    assert_eq!(first.metric("reverb_scaling_questions_total").await, 13);
    assert_eq!(second.metric("reverb_scaling_questions_total").await, 10);
    for server in [&first, &second] {
        assert_eq!(server.metric("reverb_scaling_partial_answers_total").await, 0);
        assert_eq!(
            server.metric("reverb_scaling_dropped_total{reason=\"invalid\"}").await,
            0
        );
    }
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn asks_in_plain_json_and_reports_what_arrived_when_a_server_never_answers() {
    let (lines, _guard) = super::Lines::capture();
    let channel = channel();
    // The wire subscribes to the channel as a server does, keeps a deadline as a server does, and never answers...
    let mut wire = Wire::open(&channel).await;
    let silent = |command: &str| {
        let mut command = ::redis::cmd(command);
        command.arg(format!("{channel}:nodes"));
        if command
            .args_iter()
            .next()
            .is_some_and(|name| matches!(name, ::redis::Arg::Simple(b"ZADD")))
        {
            command.arg(u64::MAX / 2);
        }
        command.arg("1");

        command
    };
    let _: i64 = silent("ZADD").query_async(&mut wire.publisher).await.unwrap();
    let asking = Server::scaled(|_| {}, Some(waiting(&redis(), &channel, Duration::from_secs(2)))).await;
    asking.sharing(true).await;
    let other = Server::node(&redis(), &channel).await;
    let _near = asking.subscriber("orders", None).await;
    let _far = [
        other.subscriber("orders", None).await,
        other.subscriber("presence-room", Some(json!({ "user_id": 1 }))).await,
    ];

    assert_eq!(
        asking
            .get("/apps/app/channels", &[("info", "user_count,subscription_count")])
            .await,
        (
            StatusCode::OK,
            json!({ "channels": {
                "orders": { "subscription_count": 2 },
                "presence-room": { "user_count": 1 },
            } })
        )
    );

    // The other server's member also joins on the wire, before or after the question...
    let mut exchanged = Vec::new();
    while exchanged.len() < 2 {
        let message = wire.next().await;
        assert!(!message.contains(SECRET), "{message}");
        let message: Value = serde_json::from_str(&message).unwrap();
        if message["type"] != "message" {
            exchanged.push(message);
        }
    }
    let key = exchanged[0]["key"].as_str().unwrap().to_owned();
    let node = |browser: &Browser| browser.id.split_once('.').unwrap().0.parse::<u64>().unwrap();
    assert_eq!(
        exchanged[0],
        json!({
            "type": "metrics",
            "app_id": "app",
            "key": key,
            "payload": { "type": "channels", "filter": "", "info": ["user_count", "subscription_count"] },
            "node": node(&_near),
        })
    );
    // The server that asked starts from its own answer, so only the other server publishes one...
    assert_eq!(
        exchanged[1],
        json!({
            "type": "metrics_retrieved",
            "app_id": "app",
            "key": key,
            "payload": { "channels": {
                "orders": { "subscriptions": 1 },
                "presence-room": { "subscriptions": 1, "users": [1] },
            } },
            // Redis published the `member_added` of the server's presence member, so the answer is the server's first...
            "node": node(&_far[0]),
            "sequence": 1,
        })
    );

    assert_eq!(asking.metric("reverb_scaling_questions_total").await, 1);
    assert_eq!(asking.metric("reverb_scaling_partial_answers_total").await, 1);
    let partial = lines.logged("Scaling question answered in part");
    assert_eq!(partial.len(), 1, "{partial:?}");
    assert_eq!(
        (&partial[0]["fields"]["answered"], &partial[0]["fields"]["expected"]),
        (&json!(2), &json!(3))
    );
    assert_eq!(other.metric("reverb_scaling_partial_answers_total").await, 0);

    // Once its deadline is gone, the server that never answers is no server anyone waits for, though it still
    // listens...
    let _: i64 = silent("ZREM").query_async(&mut wire.publisher).await.unwrap();
    let answered = asking.get("/apps/app/connections", &[]);
    let answered = tokio::time::timeout(Duration::from_secs(1), answered).await;
    assert_eq!(
        answered.expect("an answer without waiting for the listener"),
        (StatusCode::OK, json!({ "connections": 3 }))
    );
    assert_eq!(asking.metric("reverb_scaling_questions_total").await, 2);
    assert_eq!(asking.metric("reverb_scaling_partial_answers_total").await, 1);
}

#[tokio::test]
async fn a_server_that_cant_reach_redis_reports_its_own_channels_as_a_server_that_doesnt_scale() {
    let scaled = Server::scaled(|_| {}, Some(scaling("redis://127.0.0.1:1", "reverb"))).await;
    let alone = Server::start(|_| {}).await;
    let mut browsers = Vec::new();
    for server in [&scaled, &alone] {
        browsers.push(server.subscriber("orders", None).await);
        browsers.push(server.subscriber("cache-prices", None).await);
        browsers.push(server.subscriber("presence-room", Some(json!({ "user_id": 1 }))).await);
        browsers.push(server.subscriber("presence-room", Some(json!({ "user_id": 1 }))).await);
        browsers.push(
            server
                .subscriber("presence-room", Some(json!({ "user_id": "2" })))
                .await,
        );
        browsers.push(server.subscriber("presence-room", None).await);
        let mut priced = event("Priced", "cache-prices");
        priced["info"] = json!("subscription_count,cache");
        server.publish(priced).await;
    }

    let info = ("info", "occupied,user_count,subscription_count,cache");
    let requests: [(&str, &[(&str, &str)]); 9] = [
        ("/apps/app/connections", &[]),
        ("/apps/app/channels", &[]),
        ("/apps/app/channels", &[info]),
        ("/apps/app/channels", &[info, ("filter_by_prefix", "presence-")]),
        ("/apps/app/channels/orders", &[info]),
        ("/apps/app/channels/presence-room", &[info]),
        ("/apps/app/channels/cache-prices", &[info]),
        ("/apps/app/channels/nobody-listens", &[info]),
        ("/apps/app/channels/presence-room/users", &[]),
    ];
    for (path, params) in requests {
        let answered = scaled.get(path, params).await;
        assert_eq!(answered.0, StatusCode::OK, "{path}");
        assert_eq!(answered, alone.get(path, params).await, "{path}");
    }
    for path in [
        "/apps/app/channels/orders/users",
        "/apps/app/channels/presence-nobody/users",
    ] {
        assert_eq!(scaled.get(path, &[]).await, alone.get(path, &[]).await, "{path}");
    }
    let mut shipped = event("OrderShipped", "orders");
    shipped["info"] = json!("subscription_count,user_count");
    let batch = json!({ "batch": [shipped, event("OrderPaid", "orders")] });
    assert_eq!(
        scaled.publish(shipped.clone()).await,
        alone.publish(shipped.clone()).await
    );
    assert_eq!(
        scaled
            .request("POST", "/apps/app/batch_events", Some(batch.clone()))
            .await,
        alone.request("POST", "/apps/app/batch_events", Some(batch)).await
    );

    // The server answers without waiting for servers it can't ask, and counts each answer as partial...
    assert_eq!(scaled.metric("reverb_scaling_questions_total").await, 14);
    assert_eq!(scaled.metric("reverb_scaling_partial_answers_total").await, 14);
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_subscription_that_stops_answering_is_replaced() {
    let (lines, _guard) = super::Lines::capture();
    let channel = channel();
    let proxy = Proxy::start().await;
    let mut redis = scaling(&proxy.url, &channel);
    redis.heartbeat = Heartbeat {
        interval: Duration::from_millis(20),
        timeout: Duration::from_secs(2),
    };
    let cut_off = Server::scaled(|_| {}, Some(redis)).await;
    cut_off.subscribed(true).await;
    let other = Server::node(&self::redis(), &channel).await;
    let mut near = cut_off.subscriber("orders", None).await;

    // While Redis answers the server's pings, the subscription stays...
    proxy.pinged(3).await;
    assert_eq!(cut_off.metric("reverb_scaling_subscription_timeouts_total").await, 0);
    assert_eq!(cut_off.metric("reverb_scaling_connected").await, 1);

    proxy.silence_connections();
    cut_off.subscribed(false).await;
    cut_off.publish(event("DuringTheOutage", "orders")).await;
    assert_eq!(near.receive().await["event"], "DuringTheOutage");

    proxy.drop_connections(false);
    cut_off.subscribed(true).await;
    other.publish(event("FromTheOther", "orders")).await;
    assert_eq!(near.receive().await["event"], "FromTheOther");

    assert_eq!(cut_off.metric("reverb_scaling_subscription_timeouts_total").await, 1);
    assert_eq!(cut_off.metric("reverb_scaling_reconnects_total").await, 1);
    assert_eq!(
        lines
            .logged("Reverb's subscription to the scaling channel stopped answering, so it's subscribing again")
            .len(),
        1
    );
    assert!(
        lines
            .logged("Reverb lost its subscription to the scaling channel, so it's subscribing again")
            .is_empty()
    );
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_publish_that_reached_redis_without_an_answer_is_delivered_once() {
    let channel = channel();
    let proxy = Proxy::start().await;
    let mut connection = ConnectionConfig::new(&proxy.url);
    connection.response_timeout = Some(Duration::from_secs(1).into());
    let cut_off = Server::scaled(|_| {}, Some(connecting(connection, &channel, Duration::from_secs(2)))).await;
    cut_off.subscribed(true).await;
    let other = Server::node(&redis(), &channel).await;
    let mut near = cut_off.subscriber("orders", None).await;
    let mut far = other.subscriber("orders", None).await;
    cut_off.publish(event("First", "orders")).await;
    assert_eq!(near.receive().await["event"], "First");
    assert_eq!(far.receive().await["event"], "First");
    cut_off.metric_reaches("reverb_scaling_published_total", 1).await;

    // Redis receives the event and sends it to every server, but the publishing server never hears that it did...
    proxy.lose_answers_to_publishers();
    cut_off.publish(event("Once", "orders")).await;
    assert_eq!(near.receive().await["event"], "Once");
    assert_eq!(far.receive().await["event"], "Once");

    // Once the publish has failed, the server knows the event came back, and doesn't deliver it again...
    cut_off.metric_reaches("reverb_scaling_published_total", 2).await;
    other.publish(event("Last", "orders")).await;
    assert_eq!(near.receive().await["event"], "Last");
    assert_eq!(far.receive().await["event"], "Last");
    assert_eq!(cut_off.metric("reverb_scaling_publish_failures_total").await, 0);
    assert_eq!(
        cut_off
            .metric("reverb_scaling_dropped_total{reason=\"duplicate\"}")
            .await,
        0
    );
}
