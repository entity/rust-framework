//! The server end to end: browsers on real WebSocket connections, and the application through
//! the signed HTTP API.

mod drain;
#[cfg(feature = "redis")]
mod scaling;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures_util::{SinkExt, StreamExt};
use md5::{Digest, Md5};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use tower::ServiceExt;

use super::app::App;
use super::channel::Node;
use super::connection::{OUTBOX_CAPACITY, WRITE_TIMEOUT, Writers};
use super::scaling::Redis;
use super::{Log, Stop, TARGET, metrics};
use crate::config::reverb::{App as Settings, ClientEvents, RateLimit, Reverb};
use crate::crypt::hmac;

const SECRET: &str = "secret";

/// The `auth_*` query of a signed API request, as the application's broadcaster sends it.
pub(super) fn signed_query(
    secret: &str,
    method: &str,
    path: &str,
    body: &[u8],
    timestamp: i64,
) -> BTreeMap<String, String> {
    let mut query = BTreeMap::from([
        ("auth_key".to_owned(), "key".to_owned()),
        ("auth_timestamp".to_owned(), timestamp.to_string()),
        ("auth_version".to_owned(), "1.0".to_owned()),
    ]);
    if !body.is_empty() {
        query.insert("body_md5".into(), hex::encode(Md5::digest(body)));
    }
    let canonical = query
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join("&");
    query.insert(
        "auth_signature".into(),
        hmac::sign(secret.as_bytes(), [format!("{method}\n{path}\n{canonical}")]),
    );

    query
}

struct Server {
    address: std::net::SocketAddr,
    router: Router,
    log: Log,
    /// Stops the server's tasks at once when it's sent `true`, as a crash does. Its connections stay open.
    stop: tokio::sync::watch::Sender<bool>,
    /// Tells the server to stop when it's sent `true`, as `SIGTERM` does.
    terminate: tokio::sync::watch::Sender<u32>,
    /// The server, which ends once it has stopped.
    running: tokio::task::JoinHandle<std::io::Result<()>>,
    /// What the server's requests and connections share, for the tests that put the server in a state that
    /// requests can't.
    #[cfg_attr(
        not(feature = "redis"),
        expect(dead_code, reason = "only the tests of servers that scale use it")
    )]
    shared: Arc<super::Shared>,
}

impl Server {
    async fn start(configure: impl FnOnce(&mut Settings)) -> Self {
        Self::scaled(configure, None).await
    }

    /// A server that shares its events with the other servers on `scaling`'s channel.
    async fn scaled(configure: impl FnOnce(&mut Settings), scaling: Option<Redis>) -> Self {
        Self::stopping_within(Duration::from_secs(4), configure, scaling).await
    }

    /// A server that takes at most `window` to stop once it's told to.
    async fn stopping_within(window: Duration, configure: impl FnOnce(&mut Settings), scaling: Option<Redis>) -> Self {
        let mut settings = Settings::new("app", "key", SECRET);
        configure(&mut settings);
        let reverb = Reverb {
            apps: vec![settings],
            ..Reverb::default()
        };

        Self::serving(reverb, window, scaling).await
    }

    /// A server that keeps serving for `delay` once it's told to stop, and then takes at most `window` to.
    async fn stopping_after(delay: Duration, window: Duration) -> Self {
        let reverb = Reverb {
            apps: vec![Settings::new("app", "key", SECRET)],
            shutdown_delay: delay.into(),
            ..Reverb::default()
        };

        Self::serving(reverb, window, None).await
    }

    /// A server with the settings `reverb`, which may name several applications.
    async fn serving(reverb: Reverb, window: Duration, scaling: Option<Redis>) -> Self {
        let log = Log::default().measured();
        let mut server = super::Server::new(&reverb, scaling, log.clone(), Writers::new(1, 0));
        server.window = window;
        let stop = server.shared.shutdown.clone();
        let shared = Arc::clone(&server.shared);
        let router = server.router.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (terminate, terminated) = tokio::sync::watch::channel(0);
        // A test that drops its server leaves it running, as the tests that came first expect...
        let told = |times: u32| {
            let mut terminated = terminated.clone();
            async move {
                if terminated.wait_for(|told| *told >= times).await.is_err() {
                    std::future::pending::<()>().await;
                }
            }
        };
        let told = Stop {
            again: Box::pin(told(2)),
            ..Stop::on(told(1))
        };
        let running = tokio::spawn(server.run(listener, None, None, told));

        Self {
            address,
            router,
            log,
            stop,
            terminate,
            running,
            shared,
        }
    }

    /// Tells the server to stop, as `SIGTERM` does.
    fn terminate(&self) {
        self.terminate.send_modify(|told| *told += 1);
    }

    /// Waits until the server has stopped, which it has to within `window`.
    async fn stopped(&mut self, window: Duration) {
        tokio::time::timeout(window, &mut self.running)
            .await
            .expect("the server stops within its window")
            .unwrap()
            .unwrap();
    }

    async fn connect(&self, key: &str) -> Browser {
        self.connect_from(key, None).await
    }

    /// A connection from a page of `origin`, as a browser names it.
    async fn connect_from(&self, key: &str, origin: Option<&str>) -> Browser {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

        let mut request = format!("ws://{}/app/{key}?protocol=7", self.address)
            .into_client_request()
            .unwrap();
        if let Some(origin) = origin {
            request.headers_mut().insert("origin", origin.parse().unwrap());
        }
        let (socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();

        Browser {
            socket,
            id: String::new(),
        }
    }

    /// A browser whose connection is established, with its socket ID.
    async fn browser(&self) -> Browser {
        let mut browser = self.connect("key").await;
        let established = browser.receive().await;
        assert_eq!(established["event"], "pusher:connection_established");
        browser.id = established["data"]["socket_id"].as_str().unwrap().to_owned();

        browser
    }

    /// A browser with an established connection whose socket takes only a few kilobytes, so the
    /// server's writes to it soon have to wait.
    async fn stalled_browser(&self) -> Browser {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        let stream = socket.connect(self.address).await.unwrap();
        let url = format!("ws://{}/app/key?protocol=7", self.address);
        let (socket, _) = tokio_tungstenite::client_async(url, MaybeTlsStream::Plain(stream))
            .await
            .unwrap();
        let mut stalled = Browser {
            socket,
            id: String::new(),
        };
        stalled.receive().await;

        stalled
    }

    /// The content type and body of `GET /metrics`.
    async fn metrics(&self) -> (String, String) {
        let response = metrics::router(Arc::clone(self.log.metrics.as_ref().unwrap()))
            .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let content_type = response.headers()["content-type"].to_str().unwrap().to_owned();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();

        (content_type, String::from_utf8(body.to_vec()).unwrap())
    }

    async fn request(&self, method: &str, path: &str, body: Option<Value>) -> (StatusCode, Value) {
        self.request_signed(SECRET, method, path, body).await
    }

    /// A request that the application with `secret` signed.
    async fn request_signed(&self, secret: &str, method: &str, path: &str, body: Option<Value>) -> (StatusCode, Value) {
        let body = body.map(|body| body.to_string().into_bytes()).unwrap_or_default();
        let response = self.send(signed(secret, method, path, body)).await;
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();

        (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
    }

    async fn send(&self, request: Request<Body>) -> axum::response::Response {
        self.router.clone().oneshot(request).await.unwrap()
    }

    /// The status and text of the answer to `request`.
    async fn answer(&self, request: Request<Body>) -> (StatusCode, String) {
        let response = self.send(request).await;
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();

        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    async fn publish(&self, event: Value) -> (StatusCode, Value) {
        self.request("POST", "/apps/app/events", Some(event)).await
    }
}

/// A request to the HTTP API with `body`, signed with `secret` as the application's broadcaster signs it.
fn signed(secret: &str, method: &str, path: &str, body: Vec<u8>) -> Request<Body> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let query = signed_query(secret, method, path, &body, now.try_into().unwrap());
    let query = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(&query)
        .finish();

    Request::builder()
        .method(method)
        .uri(format!("{path}?{query}"))
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap()
}

struct Browser {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
    id: String,
}

impl Browser {
    /// The next message, with its `data` decoded when it's a JSON string, as `pusher-js` reads it.
    async fn receive(&mut self) -> Value {
        let message = tokio::time::timeout(Duration::from_secs(5), self.socket.next())
            .await
            .expect("a message within five seconds")
            .expect("an open connection")
            .unwrap();
        let mut message: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
        if let Some(Value::String(data)) = message.get("data")
            && let Ok(data) = serde_json::from_str::<Value>(data)
        {
            message["data"] = data;
        }

        message
    }

    async fn receives_nothing(&mut self) {
        let next = tokio::time::timeout(Duration::from_millis(200), self.socket.next()).await;

        assert!(next.is_err(), "expected no message, got {next:?}");
    }

    /// Reads the connection's messages until the server has closed it. Returns the code it closed the connection
    /// with, if it gave one.
    async fn closed(&mut self) -> Option<u16> {
        let mut code = None;
        while let Some(Ok(message)) = tokio::time::timeout(Duration::from_secs(5), self.socket.next())
            .await
            .expect("the connection closes within five seconds")
        {
            if let WsMessage::Close(Some(frame)) = message {
                code = Some(frame.code.into());
            }
        }

        code
    }

    async fn send(&mut self, message: Value) {
        self.socket.send(WsMessage::text(message.to_string())).await.unwrap();
    }

    /// The messages up to the close frame that tells the browser to connect again, which a server sends as it
    /// stops. Pusher clients connect again at once on its code, and after a second without one. No `pusher:error`
    /// comes before it, which they'd report as a second error.
    async fn drained(&mut self) -> Vec<Value> {
        let mut received = Vec::new();
        loop {
            let message = tokio::time::timeout(Duration::from_secs(5), self.socket.next())
                .await
                .expect("a message within five seconds")
                .expect("an open connection")
                .unwrap();
            match message {
                WsMessage::Close(frame) => {
                    let frame = frame.expect("a close frame with a code");
                    assert_eq!(
                        (u16::from(frame.code), frame.reason.as_str()),
                        (4200, "Server is stopping")
                    );
                    break;
                }
                message => {
                    let mut message: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
                    assert_ne!(message["event"], "pusher:error", "{message}");
                    if let Some(Value::String(data)) = message.get("data")
                        && let Ok(data) = serde_json::from_str::<Value>(data)
                    {
                        message["data"] = data;
                    }
                    received.push(message);
                }
            }
        }
        self.closed().await;

        received
    }

    fn auth(&self, channel: &str, channel_data: Option<&str>) -> String {
        let mut message = format!("{}:{channel}", self.id);
        if let Some(data) = channel_data {
            message = format!("{message}:{data}");
        }

        format!("key:{}", hmac::sign(SECRET.as_bytes(), [message]))
    }

    async fn subscribe(&mut self, channel: &str, member: Option<Value>) -> Value {
        let channel_data = member.map(|member| member.to_string());
        let auth = (!channel.starts_with("cache") && channel.contains('-'))
            .then(|| self.auth(channel, channel_data.as_deref()));
        self.send(json!({
            "event": "pusher:subscribe",
            "data": { "channel": channel, "auth": auth, "channel_data": channel_data },
        }))
        .await;

        self.receive().await
    }
}

/// The lines the server logs while a test runs, as JSON.
#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<u8>>>);

impl Lines {
    fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        // With one live thread-local subscriber, tracing decides whether a log line is enabled on whichever thread...
        // reaches it first, so a test thread without one caches the line as disabled...
        // A second subscriber, registered for the whole run, prevents that caching...
        static REGISTERED: std::sync::LazyLock<tracing::Dispatch> = std::sync::LazyLock::new(|| {
            let dispatch = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
            drop(tracing::dispatcher::set_default(&dispatch));
            dispatch
        });
        std::sync::LazyLock::force(&REGISTERED);

        let lines = Self::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .json()
            .with_writer(lines.clone())
            .finish();

        (lines, tracing::subscriber::set_default(subscriber))
    }

    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }

    /// The server's lines that say `message`.
    fn logged(&self, message: &str) -> Vec<Value> {
        self.text()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|line| line["target"] == TARGET && line["fields"]["message"] == message)
            .collect()
    }
}

impl std::io::Write for Lines {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Lines {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[tokio::test]
async fn publishes_events_to_subscribers_except_the_sender() {
    let server = Server::start(|_| {}).await;
    let mut sender = server.browser().await;
    let mut other = server.browser().await;
    for browser in [&mut sender, &mut other] {
        let succeeded = browser.subscribe("orders", None).await;
        assert_eq!(succeeded["event"], "pusher_internal:subscription_succeeded");
        assert_eq!(succeeded["channel"], "orders");
    }

    let (status, body) = server
        .publish(json!({
            "name": "OrderShipped",
            "channels": ["orders", "nobody-listens"],
            "data": "{\"order_id\":42}",
            "socket_id": sender.id,
            "info": "subscription_count",
        }))
        .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        json!({ "channels": { "orders": { "subscription_count": 2 }, "nobody-listens": {} } })
    );
    assert_eq!(
        other.receive().await,
        json!({ "event": "OrderShipped", "channel": "orders", "data": { "order_id": 42 } })
    );
    sender.receives_nothing().await;

    let (status, body) = server.request("GET", "/apps/app/connections", None).await;
    assert_eq!((status, body), (StatusCode::OK, json!({ "connections": 2 })));
}

#[tokio::test]
async fn each_server_hands_out_socket_ids_no_other_server_does() {
    let (first, second) = (Server::start(|_| {}).await, Server::start(|_| {}).await);
    let near = [first.browser().await, first.browser().await];
    let far = [second.browser().await, second.browser().await];

    let parts = |browser: &Browser| {
        let (server, sequence) = browser.id.split_once('.').unwrap();
        for digits in [server, sequence] {
            assert!(
                !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()),
                "{}",
                browser.id
            );
        }

        (server.to_owned(), sequence.to_owned())
    };
    let ([near_first, near_second], [far_first, far_second]) = (near.each_ref().map(parts), far.each_ref().map(parts));
    assert_eq!(near_first.0, near_second.0);
    assert_eq!(far_first.0, far_second.0);
    assert_ne!(near_first.0, far_first.0);
    assert_ne!(near_first.1, near_second.1);
    assert_ne!(far_first.1, far_second.1);
}

#[tokio::test]
async fn private_channels_need_a_signature_for_this_socket() {
    let server = Server::start(|_| {}).await;
    let mut browser = server.browser().await;
    let mut thief = server.browser().await;

    let stolen = browser.auth("private-orders.1", None);
    thief
        .send(json!({ "event": "pusher:subscribe", "data": { "channel": "private-orders.1", "auth": stolen } }))
        .await;
    let refused = thief.receive().await;
    assert_eq!(refused["event"], "pusher:error");
    assert_eq!(
        refused["data"],
        json!({ "code": 4009, "message": "Connection is unauthorized" })
    );

    let succeeded = browser.subscribe("private-orders.1", None).await;
    assert_eq!(succeeded["event"], "pusher_internal:subscription_succeeded");

    let (_, body) = server.request("GET", "/apps/app/channels", None).await;
    assert_eq!(body, json!({ "channels": { "private-orders.1": {} } }));
}

#[tokio::test]
async fn presence_channels_track_members_across_their_tabs() {
    let server = Server::start(|_| {}).await;
    let taylor = json!({ "user_id": 1, "user_info": { "name": "Taylor" } });
    let mut first = server.browser().await;
    let mut second_tab = server.browser().await;
    let mut jess = server.browser().await;

    first.subscribe("presence-team.1", Some(taylor.clone())).await;
    let here = second_tab.subscribe("presence-team.1", Some(taylor.clone())).await;
    assert_eq!(
        here["data"],
        json!({ "presence": { "count": 1, "ids": [1], "hash": { "1": { "name": "Taylor" } } } })
    );
    first.receives_nothing().await;

    let here = jess
        .subscribe(
            "presence-team.1",
            Some(json!({ "user_id": "2", "user_info": { "name": "Jess" } })),
        )
        .await;
    assert_eq!(here["data"]["presence"]["ids"], json!([1, "2"]));
    for browser in [&mut first, &mut second_tab] {
        let added = browser.receive().await;
        assert_eq!(added["event"], "pusher_internal:member_added");
        assert_eq!(
            added["data"],
            json!({ "user_id": "2", "user_info": { "name": "Jess" } })
        );
    }

    let (_, users) = server
        .request("GET", "/apps/app/channels/presence-team.1/users", None)
        .await;
    assert_eq!(users, json!({ "users": [{ "id": 1 }, { "id": "2" }] }));

    // Taylor's first tab leaving doesn't remove her while her second tab stays...
    first.socket.close(None).await.unwrap();
    jess.receives_nothing().await;
    second_tab.socket.close(None).await.unwrap();
    let removed = jess.receive().await;
    assert_eq!(removed["event"], "pusher_internal:member_removed");
    assert_eq!(removed["data"], json!({ "user_id": 1 }));
}

#[tokio::test]
async fn whispers_reach_other_members_with_the_senders_user_id() {
    let server = Server::start(|_| {}).await;
    let mut taylor = server.browser().await;
    let mut jess = server.browser().await;
    let mut outsider = server.browser().await;
    taylor.subscribe("presence-chat", Some(json!({ "user_id": 1 }))).await;
    jess.subscribe("presence-chat", Some(json!({ "user_id": 2 }))).await;
    taylor.receive().await;

    taylor
        .send(json!({
            "event": "client-typing",
            "channel": "presence-chat",
            "data": { "name": "Taylor" },
            "user_id": 2,
        }))
        .await;
    assert_eq!(
        jess.receive().await,
        json!({ "event": "client-typing", "channel": "presence-chat", "data": { "name": "Taylor" }, "user_id": 1 })
    );
    taylor.receives_nothing().await;

    outsider
        .send(json!({ "event": "client-typing", "channel": "presence-chat", "data": {} }))
        .await;
    assert_eq!(outsider.receive().await["data"]["code"], 4009);
    jess.receives_nothing().await;
}

#[tokio::test]
async fn nobody_sends_client_events_to_a_public_channel() {
    for mode in [ClientEvents::Members, ClientEvents::All] {
        let server = Server::start(|app| app.client_events = mode).await;
        let mut sender = server.browser().await;
        let mut visitor = server.browser().await;
        sender.subscribe("orders", None).await;
        visitor.subscribe("orders", None).await;
        sender.subscribe("cache-prices", None).await;
        sender.receive().await;

        // Anyone may subscribe to a public channel, so its subscribers only hear from the application...
        for channel in ["orders", "cache-prices"] {
            sender
                .send(json!({ "event": "client-typing", "channel": channel, "data": {} }))
                .await;
            assert_eq!(
                sender.receive().await["data"],
                json!({
                    "code": 4301,
                    "message": "Client events are only supported on private and presence channels.",
                })
            );
        }
        visitor.receives_nothing().await;
    }
}

#[tokio::test]
async fn an_application_may_accept_client_events_on_its_public_channels() {
    let server = Server::start(|app| app.public_client_events = true).await;
    let mut sender = server.browser().await;
    let mut visitor = server.browser().await;
    let mut outsider = server.browser().await;
    for channel in ["orders", "cache-prices"] {
        sender.subscribe(channel, None).await;
        visitor.subscribe(channel, None).await;
    }
    for browser in [&mut sender, &mut visitor] {
        assert_eq!(browser.receive().await["event"], "pusher:cache_miss");
    }

    // A public channel has no members with a user ID, so the event carries none, as on PHP Reverb...
    let typing = |channel: &str| json!({ "event": "client-typing", "channel": channel, "data": { "name": "Taylor" } });
    sender.send(typing("orders")).await;
    assert_eq!(visitor.receive().await, typing("orders"));
    sender.receives_nothing().await;

    // Only its subscribers send them, while the application accepts client events from members...
    outsider.send(typing("orders")).await;
    assert_eq!(outsider.receive().await["data"]["code"], 4009);

    // Anyone may subscribe to a public cache channel, so a later subscriber isn't sent what one of them said...
    sender.send(typing("cache-prices")).await;
    assert_eq!(visitor.receive().await, typing("cache-prices"));
    outsider.subscribe("cache-prices", None).await;
    assert_eq!(outsider.receive().await["event"], "pusher:cache_miss");
}

#[tokio::test]
async fn a_presence_channel_lists_as_many_members_as_its_application_says() {
    let server = Server::start(|app| app.max_listed_members = Some(2)).await;
    let mut browsers = Vec::new();
    for user in 1..=3 {
        let mut browser = server.browser().await;
        let subscribed = browser
            .subscribe("presence-chat", Some(json!({ "user_id": user })))
            .await;
        // Every member is counted, and the first two are listed...
        assert_eq!(
            subscribed["data"]["presence"],
            json!({
                "count": user,
                "ids": (1..=user.min(2)).collect::<Vec<_>>(),
                "hash": (1..=user.min(2)).map(|id| (id.to_string(), json!({}))).collect::<serde_json::Map<_, _>>(),
            })
        );
        browsers.push(browser);
    }

    // The members who aren't listed still join, and are still told who joins and leaves...
    let first = &mut browsers[0];
    for user in [2, 3] {
        let added = first.receive().await;
        assert_eq!(
            (&added["event"], &added["data"]["user_id"]),
            (&json!("pusher_internal:member_added"), &json!(user))
        );
    }
    let (status, users) = server
        .request("GET", "/apps/app/channels/presence-chat/users", None)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(users["users"].as_array().unwrap().len(), 3);
    let mut third = browsers.pop().unwrap();
    third.socket.close(None).await.unwrap();
    assert_eq!(browsers[0].receive().await["event"], "pusher_internal:member_removed");
}

#[tokio::test]
async fn serves_each_application_with_its_own_credentials_and_settings() {
    let mut admin = Settings::new("admin", "admin-key", "admin-secret");
    admin.allowed_origins = vec!["admin.example.com".into()];
    admin.max_connections = Some(1);
    admin.activity_timeout = Duration::from_secs(10).into();
    let reverb = Reverb {
        apps: vec![Settings::new("app", "key", SECRET), admin],
        ..Reverb::default()
    };
    let (lines, _guard) = Lines::capture();
    let server = Server::serving(reverb, Duration::from_secs(4), None).await;

    // Each application's settings apply to the connections that name its key...
    let mut visitor = server.browser().await;
    let mut editor = server
        .connect_from("admin-key", Some("https://admin.example.com"))
        .await;
    let established = editor.receive().await;
    assert_eq!(established["data"]["activity_timeout"], 10);
    let mut stranger = server.connect_from("admin-key", Some("https://example.com")).await;
    assert_eq!(stranger.receive().await["data"]["code"], 4004);
    let _second = server.browser().await;

    // A channel belongs to its application, whatever its name...
    visitor.subscribe("orders", None).await;
    editor.subscribe("orders", None).await;
    let shipped = json!({ "name": "OrderShipped", "channel": "orders", "data": "{}" });
    let (status, _) = server
        .request_signed("admin-secret", "POST", "/apps/admin/events", Some(shipped.clone()))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(editor.receive().await["event"], "OrderShipped");
    visitor.receives_nothing().await;

    // One application's secret signs nothing for another...
    let (status, _) = server.request("POST", "/apps/admin/events", Some(shipped)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (_, connections) = server.request("GET", "/apps/app/connections", None).await;
    assert_eq!(connections, json!({ "connections": 1 }));

    // The metrics and the log name the application...
    let (_, metrics) = server.metrics().await;
    for line in [
        "reverb_connections{app=\"app\"} 2\n",
        "reverb_connections{app=\"admin\"} 1\n",
        "reverb_errors_total{app=\"admin\",code=\"4004\"} 1\n",
        "reverb_errors_total{app=\"app\",code=\"4004\"} 0\n",
        "reverb_events_published_total{app=\"admin\"} 1\n",
        "reverb_events_published_total{app=\"app\"} 0\n",
        "reverb_channels{app=\"admin\",type=\"public\"} 1\n",
    ] {
        assert!(metrics.contains(line), "{line} in {metrics}");
    }
    let published = lines.logged("Event published");
    assert_eq!(published.len(), 1);
    assert_eq!(published[0]["fields"]["app"], "admin");
    let created: Vec<Value> = lines
        .logged("Channel created")
        .into_iter()
        .map(|line| line["fields"]["app"].clone())
        .collect();
    assert_eq!(created, ["app", "admin"]);
}

#[tokio::test]
async fn an_application_thats_full_says_so_before_it_looks_at_the_origin() {
    let server = Server::start(|app| {
        app.max_connections = Some(1);
        app.allowed_origins = vec!["*.example.com".into()];
    })
    .await;

    // PHP Reverb checks the two in this order...
    let mut stranger = server.connect_from("key", Some("https://example.org")).await;
    assert_eq!(
        stranger.receive().await["data"],
        json!({ "code": 4009, "message": "Origin not allowed" })
    );
    let mut first = server.connect_from("key", Some("https://app.example.com")).await;
    assert_eq!(first.receive().await["event"], "pusher:connection_established");
    for origin in ["https://example.org", "https://app.example.com"] {
        let mut late = server.connect_from("key", Some(origin)).await;
        assert_eq!(late.receive().await["data"]["code"], 4004, "{origin}");
    }
}

#[tokio::test]
async fn answers_unknown_paths_and_methods_as_php_reverb_does() {
    for path in ["", "/reverb"] {
        let reverb = Reverb {
            path: path.to_owned(),
            apps: vec![Settings::new("app", "key", SECRET)],
            ..Reverb::default()
        };
        let server = Server::serving(reverb, Duration::from_secs(4), None).await;
        let get = |uri: String| Request::get(uri).body(Body::empty()).unwrap();

        assert_eq!(
            server.answer(get(format!("{path}/nowhere"))).await,
            (StatusCode::NOT_FOUND, "Not found.".to_owned())
        );
        assert_eq!(
            server.answer(get("/".to_owned())).await,
            (StatusCode::NOT_FOUND, "Not found.".to_owned())
        );
        let response = server.send(get(format!("{path}/apps/app/events"))).await;
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(response.headers()["allow"], "POST");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(body, "Method not allowed.");
        let (status, health) = server.request("GET", &format!("{path}/up"), None).await;
        assert_eq!((status, health), (StatusCode::OK, json!({ "health": "OK" })));
    }
}

#[tokio::test]
async fn a_request_counts_its_headers_and_body_towards_the_largest_request() {
    let (lines, _guard) = Lines::capture();
    let reverb = Reverb {
        max_request_size: 1000,
        apps: vec![Settings::new("app", "key", SECRET)],
        ..Reverb::default()
    };
    let server = Server::serving(reverb, Duration::from_secs(4), None).await;
    let too_large = (StatusCode::PAYLOAD_TOO_LARGE, "Payload too large.".to_owned());
    let event = |data: usize| {
        let event = json!({ "name": "OrderShipped", "channel": "orders", "data": "x".repeat(data) });

        signed(SECRET, "POST", "/apps/app/events", event.to_string().into_bytes())
    };

    // A body that fits on its own is too large once the request's line and headers are counted...
    assert_eq!(server.send(event(100)).await.status(), StatusCode::OK);
    assert_eq!(server.answer(event(900)).await, too_large);

    // The headers count on their own, for a request without a body...
    let padded = |padding: usize| {
        let mut request = signed(SECRET, "GET", "/apps/app/connections", Vec::new());
        request
            .headers_mut()
            .insert("cookie", "x".repeat(padding).parse().unwrap());

        request
    };
    assert_eq!(server.send(padded(100)).await.status(), StatusCode::OK);
    assert_eq!(server.answer(padded(1000)).await, too_large);

    // A body that doesn't say how long it is counts as it's read...
    let streamed = |data: usize| {
        let (parts, body) = event(data).into_parts();
        let chunks = futures_util::stream::once(async move { axum::body::to_bytes(body, usize::MAX).await });

        Request::from_parts(parts, Body::from_stream(chunks))
    };
    assert_eq!(server.send(streamed(100)).await.status(), StatusCode::OK);
    assert_eq!(server.answer(streamed(900)).await, too_large);

    // The request that opens a WebSocket counts too, which a browser's cookies can make large...
    let open = |padding: usize| {
        let mut request = Request::get("/app/key?protocol=7").body(Body::empty()).unwrap();
        for (name, value) in [
            ("connection", "upgrade"),
            ("upgrade", "websocket"),
            ("sec-websocket-version", "13"),
            ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
        ] {
            request.headers_mut().insert(name, value.parse().unwrap());
        }
        request
            .headers_mut()
            .insert("cookie", "x".repeat(padding).parse().unwrap());

        request
    };
    assert_eq!(server.answer(open(1000)).await, too_large);
    assert_ne!(server.send(open(100)).await.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // A browser the server refuses this way keeps trying, so the server counts and logs each refusal, with the
    // request's kind and size and nothing of what its headers held...
    let (_, metrics) = server.metrics().await;
    assert!(
        metrics.contains(
            "\nreverb_requests_too_large_total{kind=\"websocket\"} 1\nreverb_requests_too_large_total{kind=\"api\"} 3\n"
        ),
        "{metrics}"
    );
    let refused = lines.logged("Request refused as too large");
    assert_eq!(refused.len(), 4);
    let opening = &refused[3]["fields"];
    assert_eq!(
        (
            &refused[3]["level"],
            &opening["kind"],
            &opening["limit"],
            &opening["body"]
        ),
        (&json!("DEBUG"), &json!("websocket"), &json!(1000), &json!(0))
    );
    assert!(opening["head"].as_u64().is_some_and(|head| head > 1000), "{opening}");
    assert_eq!(
        refused
            .iter()
            .map(|line| line["fields"]["kind"].clone())
            .collect::<Vec<_>>(),
        ["api", "api", "api", "websocket"]
    );
    assert!(!lines.text().contains("xxxxxxxx"));
}

#[tokio::test]
async fn cache_channels_replay_their_latest_event() {
    let server = Server::start(|_| {}).await;
    let mut early = server.browser().await;
    early.subscribe("cache-prices", None).await;
    assert_eq!(
        early.receive().await,
        json!({ "event": "pusher:cache_miss", "channel": "cache-prices" })
    );

    server
        .publish(json!({ "name": "PriceChanged", "channel": "cache-prices", "data": "{\"price\":10}" }))
        .await;
    early.receive().await;

    let mut late = server.browser().await;
    late.subscribe("cache-prices", None).await;
    assert_eq!(
        late.receive().await,
        json!({ "event": "PriceChanged", "channel": "cache-prices", "data": { "price": 10 } })
    );
}

#[tokio::test]
async fn refuses_unknown_keys_and_connections_over_the_limit() {
    let server = Server::start(|app| app.max_connections = Some(1)).await;

    let mut unknown = server.connect("wrong").await;
    assert_eq!(unknown.receive().await["data"]["code"], 4001);

    let _first = server.browser().await;
    let mut second = server.connect("key").await;
    assert_eq!(
        second.receive().await["data"],
        json!({ "code": 4004, "message": "Application is over connection quota" })
    );
}

#[tokio::test]
async fn the_api_rejects_bad_signatures_and_invalid_events() {
    let server = Server::start(|_| {}).await;

    let request = Request::post("/apps/app/events?auth_key=key&auth_timestamp=1&auth_signature=nope")
        .body(Body::from("{}"))
        .unwrap();
    let response = server.router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let (status, errors) = server.publish(json!({ "name": "OrderShipped", "data": 5 })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        errors,
        json!({
            "data": ["The data field must be a string."],
            "channels": ["The channels field is required when channel is not present."],
            "channel": ["The channel field is required when channels is not present."],
        })
    );

    let (status, _) = server.request("GET", "/apps/other/connections", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_churning_on_a_channel_keep_one_consistent_member_list() {
    const MEMBERS: u64 = 8;
    const ROUNDS: usize = 200;
    let server = Server::start(|_| {}).await;
    // Dropping the set stops every member as soon as one of them fails...
    let mut tasks = tokio::task::JoinSet::new();
    let (settled, mut settling) = tokio::sync::mpsc::channel::<()>(usize::try_from(MEMBERS).unwrap());
    for user in 0..MEMBERS {
        let browser = server.browser().await;
        let settled = settled.clone();
        tasks.spawn(async move {
            let data = json!({ "user_id": user }).to_string();
            let subscribe = json!({
                "event": "pusher:subscribe",
                "data": {
                    "channel": "presence-churn",
                    "auth": browser.auth("presence-churn", Some(&data)),
                    "channel_data": data,
                },
            });
            let id = browser.id;
            let (mut sending, mut receiving) = browser.socket.split();
            // Empty and refill the channel while the other members do the same...
            let churn = async {
                let unsubscribe = json!({ "event": "pusher:unsubscribe", "data": { "channel": "presence-churn" } });
                for _ in 0..ROUNDS {
                    for message in [&subscribe, &unsubscribe] {
                        sending.send(WsMessage::text(message.to_string())).await.unwrap();
                    }
                }
                sending.send(WsMessage::text(subscribe.to_string())).await.unwrap();
            };
            // The member list the last subscription received, then each join and leave after it, must...
            // add up without a member arriving twice or leaving without having arrived...
            let listen = async {
                let mut subscriptions = 0;
                let mut members = std::collections::BTreeSet::<u64>::new();
                loop {
                    let message = tokio::time::timeout(Duration::from_secs(30), receiving.next())
                        .await
                        .expect("a message within thirty seconds")
                        .expect("an open connection")
                        .unwrap();
                    let message: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
                    let data: Value = serde_json::from_str(message["data"].as_str().unwrap_or("null")).unwrap();
                    match message["event"].as_str().unwrap() {
                        "pusher_internal:subscription_succeeded" => {
                            subscriptions += 1;
                            if subscriptions == ROUNDS + 1 {
                                let ids = data["presence"]["ids"].as_array().unwrap();
                                members = ids.iter().map(|id| id.as_u64().unwrap()).collect();
                                settled.send(()).await.unwrap();
                            }
                        }
                        // The application publishes this once every member has subscribed for the last time...
                        "Settled" => return members,
                        _ if subscriptions <= ROUNDS => {}
                        "pusher_internal:member_added" => {
                            assert!(members.insert(data["user_id"].as_u64().unwrap()), "{message}");
                        }
                        "pusher_internal:member_removed" => {
                            assert!(members.remove(&data["user_id"].as_u64().unwrap()), "{message}");
                        }
                        event => panic!("unexpected {event}"),
                    }
                }
            };
            let ((), members) = tokio::join!(churn, listen);
            assert_eq!(members, (0..MEMBERS).collect(), "user {user}'s member list");

            Browser {
                socket: sending.reunite(receiving).unwrap(),
                id,
            }
        });
    }
    drop(settled);

    // A member that fails says how many connections the server closed for not reading...
    let failed = async |failure: String| -> ! {
        let (_, metrics) = server.metrics().await;
        let slow = metrics
            .lines()
            .find(|line| line.starts_with("reverb_connections_closed_total{app=\"app\",reason=\"slow\"}"))
            .unwrap_or_default()
            .to_owned();

        panic!("{failure}; {slow}")
    };
    for _ in 0..MEMBERS {
        tokio::select! {
            Some(()) = settling.recv() => {}
            Some(ended) = tasks.join_next() => failed(format!("a member ended early: {:?}", ended.err())).await,
        }
    }
    // Every join and leave is queued for every member by now, so this event is the last each of them receives...
    let (status, _) = server
        .publish(json!({ "name": "Settled", "channel": "presence-churn", "data": "{}" }))
        .await;
    assert_eq!(status, StatusCode::OK);
    let mut browsers = Vec::new();
    while let Some(ended) = tasks.join_next().await {
        match ended {
            Ok(browser) => browsers.push(browser),
            Err(failure) => failed(failure.to_string()).await,
        }
    }

    let (_, users) = server
        .request("GET", "/apps/app/channels/presence-churn/users", None)
        .await;
    assert_eq!(users["users"].as_array().unwrap().len(), 8);

    // Every member is subscribed to the channel the application publishes to, rather than to one...
    // the server forgot as it emptied...
    let (status, _) = server
        .publish(json!({ "name": "Ping", "channel": "presence-churn", "data": "{}" }))
        .await;
    assert_eq!(status, StatusCode::OK);
    for browser in &mut browsers {
        assert_eq!(browser.receive().await["event"], "Ping");
    }
}

#[tokio::test]
async fn a_connection_that_stops_reading_doesnt_hold_up_the_others() {
    let server = Server::start(|_| {}).await;
    let mut stalled = server.stalled_browser().await;
    stalled.subscribe("orders", None).await;
    let mut reading = server.browser().await;
    reading.subscribe("orders", None).await;

    // Every write takes the server's one turn, which the stalled browser's write gives up...
    let data = "x".repeat(9000);
    for _ in 0..600 {
        let (status, _) = server
            .publish(json!({ "name": "Tick", "channel": "orders", "data": data }))
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(reading.receive().await["event"], "Tick");
    }
}

#[tokio::test]
async fn serves_secure_websockets_with_the_configured_certificate() {
    use rustls::pki_types::pem::PemObject as _;
    use rustls::pki_types::{CertificateDer, ServerName};

    let mut tls = crate::config::reverb::Tls::new("src/reverb/testdata/localhost.pem");
    tls.key = Some("src/reverb/testdata/localhost-key.pem".into());
    let tls = super::tls::config(&tls, std::path::Path::new(env!("CARGO_MANIFEST_DIR")))
        .unwrap()
        .config;
    let settings = Reverb {
        apps: vec![Settings::new("app", "key", SECRET)],
        ..Reverb::default()
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        super::serve(
            listener,
            &settings,
            Some(tls),
            None,
            None,
            Log::default(),
            Stop::on(std::future::pending()),
        )
        .await
    });

    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(include_bytes!("testdata/ca.pem")).unwrap())
        .unwrap();
    let client = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let stream = tokio_rustls::TlsConnector::from(Arc::new(client))
        .connect(
            ServerName::try_from("localhost").unwrap(),
            TcpStream::connect(address).await.unwrap(),
        )
        .await
        .unwrap();
    let url = format!("wss://localhost:{}/app/key?protocol=7", address.port());
    let (mut socket, _) = tokio_tungstenite::client_async(url, stream).await.unwrap();
    let established = socket.next().await.unwrap().unwrap();
    assert!(
        established
            .to_text()
            .unwrap()
            .starts_with(r#"{"event":"pusher:connection_established""#),
        "{established}"
    );

    // The port speaks only TLS...
    let url = format!("ws://localhost:{}/app/key?protocol=7", address.port());
    assert!(
        tokio_tungstenite::client_async(url, TcpStream::connect(address).await.unwrap())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn asks_connections_for_a_certificate_and_a_tls_version_when_configured() {
    use rustls::pki_types::pem::PemObject as _;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};

    let mut tls = crate::config::reverb::Tls::new("src/reverb/testdata/localhost.pem");
    tls.key = Some("src/reverb/testdata/localhost-key.pem".into());
    tls.min_version = crate::config::reverb::TlsVersion::V1_3;
    tls.client_ca = Some("src/reverb/testdata/client-ca.pem".into());
    let tls = super::tls::config(&tls, std::path::Path::new(env!("CARGO_MANIFEST_DIR")))
        .unwrap()
        .config;
    let settings = Reverb {
        apps: vec![Settings::new("app", "key", SECRET)],
        ..Reverb::default()
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        super::serve(
            listener,
            &settings,
            Some(tls),
            None,
            None,
            Log::default(),
            Stop::on(std::future::pending()),
        )
        .await
    });

    let roots = || {
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(CertificateDer::from_pem_slice(include_bytes!("testdata/ca.pem")).unwrap())
            .unwrap();

        roots
    };
    let certificate = || {
        let pem = include_bytes!("testdata/client.pem");

        (
            vec![CertificateDer::from_pem_slice(pem).unwrap()],
            PrivateKeyDer::from_pem_slice(pem).unwrap(),
        )
    };
    // Whether a connection with `client`'s settings gets as far as its first message...
    let established = async |client: rustls::ClientConfig| {
        let stream = tokio_rustls::TlsConnector::from(Arc::new(client))
            .connect(
                ServerName::try_from("localhost").unwrap(),
                TcpStream::connect(address).await.unwrap(),
            )
            .await
            .ok()?;
        let url = format!("wss://localhost:{}/app/key?protocol=7", address.port());
        let (mut socket, _) = tokio_tungstenite::client_async(url, stream).await.ok()?;

        socket.next().await?.ok()
    };

    let (chain, key) = certificate();
    let trusted = rustls::ClientConfig::builder()
        .with_root_certificates(roots())
        .with_client_auth_cert(chain, key)
        .unwrap();
    let message = established(trusted).await.expect("a connection with a certificate");
    assert!(
        message
            .to_text()
            .unwrap()
            .starts_with(r#"{"event":"pusher:connection_established""#),
        "{message}"
    );

    // A connection without a certificate, or one that only speaks TLS 1.2, is turned away...
    let anonymous = rustls::ClientConfig::builder()
        .with_root_certificates(roots())
        .with_no_client_auth();
    assert!(established(anonymous).await.is_none());
    let (chain, key) = certificate();
    let outdated = rustls::ClientConfig::builder_with_protocol_versions(&[&rustls::version::TLS12])
        .with_root_certificates(roots())
        .with_client_auth_cert(chain, key)
        .unwrap();
    assert!(established(outdated).await.is_none());
}

#[tokio::test]
async fn logs_activity_without_event_data_members_or_signatures() {
    let (lines, _guard) = Lines::capture();
    let server = Server::start(|_| {}).await;
    let mut taylor = server.browser().await;
    let mut jess = server.browser().await;
    let member = json!({ "user_id": 7, "user_info": { "name": "PlantedMember" } });
    let signature = taylor.auth("presence-chat", Some(&member.to_string()));
    taylor.subscribe("presence-chat", Some(member)).await;
    jess.subscribe("presence-chat", Some(json!({ "user_id": 8 }))).await;
    taylor.receive().await;

    server
        .publish(json!({ "name": "OrderShipped", "channel": "presence-chat", "data": "{\"note\":\"PlantedData\"}" }))
        .await;
    taylor.receive().await;
    jess.receive().await;
    taylor
        .send(json!({ "event": "client-typing", "channel": "presence-chat", "data": { "text": "PlantedWhisper" } }))
        .await;
    jess.receive().await;
    jess.send(
        json!({ "event": "pusher:subscribe", "data": { "channel": "private-orders", "auth": "key:PlantedAuth" } }),
    )
    .await;
    assert_eq!(jess.receive().await["data"]["code"], 4009);
    taylor.socket.close(None).await.unwrap();
    assert_eq!(jess.receive().await["event"], "pusher_internal:member_removed");

    let fields = |message: &str| -> Vec<Value> {
        lines
            .logged(message)
            .into_iter()
            .map(|mut line| {
                line["fields"].as_object_mut().unwrap().remove("message");
                line["fields"].take()
            })
            .collect()
    };
    assert_eq!(
        fields("Connection opened"),
        [
            json!({ "app": "app", "socket": taylor.id }),
            json!({ "app": "app", "socket": jess.id })
        ]
    );
    assert_eq!(
        fields("Channel created"),
        [json!({ "app": "app", "channel": "presence-chat" })]
    );
    assert_eq!(
        fields("Connection subscribed"),
        [
            json!({ "app": "app", "socket": taylor.id, "channel": "presence-chat" }),
            json!({ "app": "app", "socket": jess.id, "channel": "presence-chat" }),
        ]
    );
    assert_eq!(
        fields("Event published"),
        [json!({ "app": "app", "event": "OrderShipped", "channel": "presence-chat", "recipients": 2 })]
    );
    assert_eq!(
        fields("Client event sent"),
        [json!({
            "app": "app",
            "socket": taylor.id,
            "event": "client-typing",
            "channel": "presence-chat",
            "recipients": 1,
        })]
    );
    assert_eq!(
        fields("Connection received an error"),
        [json!({ "app": "app", "socket": jess.id, "code": 4009, "reason": "Connection is unauthorized" })]
    );
    assert_eq!(
        fields("Connection closed"),
        [json!({ "app": "app", "socket": taylor.id, "reason": "client" })]
    );
    assert_eq!(fields("Message received").len(), 4);
    assert!(
        lines.logged("Event published")[0]["level"] == "DEBUG"
            && lines.logged("Message received")[0]["level"] == "TRACE"
    );

    let logged = lines.text();
    let signature = signature.strip_prefix("key:").unwrap();
    for planted in [
        "PlantedMember",
        "PlantedData",
        "PlantedWhisper",
        "PlantedAuth",
        signature,
        SECRET,
    ] {
        assert!(!logged.contains(planted), "`{planted}` is logged: {logged}");
    }
}

#[tokio::test]
async fn reports_metrics_in_the_prometheus_text_format() {
    let server = Server::start(|app| app.max_connections = Some(2)).await;
    let mut unknown = server.connect("wrong").await;
    assert_eq!(unknown.receive().await["data"]["code"], 4001);
    let mut first = server.browser().await;
    let mut second = server.browser().await;
    let mut third = server.connect("key").await;
    assert_eq!(third.receive().await["data"]["code"], 4004);

    first.subscribe("orders", None).await;
    second.subscribe("orders", None).await;
    second.subscribe("private-orders.1", None).await;
    server
        .publish(json!({ "name": "OrderShipped", "channels": ["orders", "nobody-listens"], "data": "{}" }))
        .await;
    first.receive().await;
    second.receive().await;
    second
        .send(json!({ "event": "client-typing", "channel": "private-orders.1", "data": {} }))
        .await;
    first.send(json!({ "event": "pusher:ping" })).await;
    first.receive().await;
    second.socket.close(None).await.unwrap();
    second.closed().await;

    let (content_type, metrics) = server.metrics().await;
    assert_eq!(content_type, "text/plain; version=0.0.4; charset=utf-8");
    assert_eq!(
        metrics,
        "\
# HELP reverb_connections The connections that are open.
# TYPE reverb_connections gauge
reverb_connections{app=\"app\"} 1
# HELP reverb_channels The channels that have subscribers.
# TYPE reverb_channels gauge
reverb_channels{app=\"app\",type=\"public\"} 1
reverb_channels{app=\"app\",type=\"private\"} 0
reverb_channels{app=\"app\",type=\"presence\"} 0
# HELP reverb_connections_opened_total The connections the server has opened.
# TYPE reverb_connections_opened_total counter
reverb_connections_opened_total{app=\"app\"} 2
# HELP reverb_connections_closed_total The connections that have closed, by the reason they closed.
# TYPE reverb_connections_closed_total counter
reverb_connections_closed_total{app=\"app\",reason=\"client\"} 1
reverb_connections_closed_total{app=\"app\",reason=\"stopped\"} 0
reverb_connections_closed_total{app=\"app\",reason=\"drained\"} 0
reverb_connections_closed_total{app=\"app\",reason=\"terminated\"} 0
reverb_connections_closed_total{app=\"app\",reason=\"slow\"} 0
reverb_connections_closed_total{app=\"app\",reason=\"rate_limited\"} 0
reverb_connections_closed_total{app=\"app\",reason=\"pruned\"} 0
reverb_connections_closed_total{app=\"app\",reason=\"write_timeout\"} 0
# HELP reverb_messages_received_total The messages connections have sent the server.
# TYPE reverb_messages_received_total counter
reverb_messages_received_total{app=\"app\"} 5
# HELP reverb_messages_sent_total The messages the server has written to connections.
# TYPE reverb_messages_sent_total counter
reverb_messages_sent_total{app=\"app\"} 8
# HELP reverb_events_published_total The events applications have published to channels that had subscribers.
# TYPE reverb_events_published_total counter
reverb_events_published_total{app=\"app\"} 1
# HELP reverb_client_events_total The client events the server has relayed.
# TYPE reverb_client_events_total counter
reverb_client_events_total{app=\"app\"} 1
# HELP reverb_errors_total The errors the server has reported to connections, by their Pusher code.
# TYPE reverb_errors_total counter
reverb_errors_total{code=\"4001\"} 1
reverb_errors_total{app=\"app\",code=\"4004\"} 1
reverb_errors_total{app=\"app\",code=\"4009\"} 0
reverb_errors_total{app=\"app\",code=\"4200\"} 0
reverb_errors_total{app=\"app\",code=\"4201\"} 0
reverb_errors_total{app=\"app\",code=\"4301\"} 0
# HELP reverb_rate_limited_total The messages the server has refused from connections over their rate limit.
# TYPE reverb_rate_limited_total counter
reverb_rate_limited_total{app=\"app\"} 0
# HELP reverb_draining Whether the server is stopping, and telling its connections to connect elsewhere.
# TYPE reverb_draining gauge
reverb_draining 0
# HELP reverb_restart_signals_total The times the server was told to restart.
# TYPE reverb_restart_signals_total counter
reverb_restart_signals_total 0
# HELP reverb_requests_too_large_total The requests the server refused as larger than it accepts, by their kind.
# TYPE reverb_requests_too_large_total counter
reverb_requests_too_large_total{kind=\"websocket\"} 0
reverb_requests_too_large_total{kind=\"api\"} 0
"
    );
}

#[tokio::test]
async fn closes_a_connection_over_a_rate_limit_that_terminates() {
    let (lines, _guard) = Lines::capture();
    let server = Server::start(|app| {
        app.rate_limit = Some(RateLimit {
            max_attempts: 1,
            decay: Duration::from_secs(60).into(),
            terminate: true,
        });
    })
    .await;
    let mut browser = server.browser().await;
    browser.subscribe("orders", None).await;

    browser.send(json!({ "event": "pusher:ping" })).await;
    assert_eq!(browser.receive().await["data"]["code"], 4301);
    browser.closed().await;

    assert_eq!(lines.logged("Connection closed")[0]["fields"]["reason"], "rate_limited");
    let (_, metrics) = server.metrics().await;
    assert!(
        metrics.contains("reverb_rate_limited_total{app=\"app\"} 1\n"),
        "{metrics}"
    );
    assert!(
        metrics.contains("reverb_connections_closed_total{app=\"app\",reason=\"rate_limited\"} 1\n"),
        "{metrics}"
    );
}

#[tokio::test]
async fn closes_a_connection_that_stops_reading_once_its_queue_fills() {
    let (lines, _guard) = Lines::capture();
    let server = Server::start(|_| {}).await;
    let mut stalled = server.stalled_browser().await;
    stalled.subscribe("orders", None).await;

    // More than the stalled browser's socket and its queue take together...
    let data = "x".repeat(9000);
    for _ in 0..OUTBOX_CAPACITY * 3 {
        server
            .publish(json!({ "name": "Tick", "channel": "orders", "data": data }))
            .await;
    }
    stalled.closed().await;

    let closed = &lines.logged("Connection closed")[0];
    assert_eq!(
        (&closed["level"], &closed["fields"]["reason"]),
        (&json!("DEBUG"), &json!("slow"))
    );
    let (_, metrics) = server.metrics().await;
    assert!(
        metrics.contains("reverb_connections_closed_total{app=\"app\",reason=\"slow\"} 1\n"),
        "{metrics}"
    );
}

#[tokio::test]
async fn closes_the_connections_of_a_user_the_application_terminates() {
    let (lines, _guard) = Lines::capture();
    let server = Server::start(|_| {}).await;
    let mut taylor = server.browser().await;
    let mut jess = server.browser().await;
    taylor.subscribe("presence-chat", Some(json!({ "user_id": 7 }))).await;
    jess.subscribe("presence-chat", Some(json!({ "user_id": 8 }))).await;
    taylor.receive().await;

    let (status, _) = server
        .request("POST", "/apps/app/users/7/terminate_connections", None)
        .await;
    assert_eq!(status, StatusCode::OK);
    taylor.closed().await;

    let closed = lines.logged("Connection closed");
    assert_eq!(closed.len(), 1, "{closed:?}");
    assert_eq!(
        (&closed[0]["fields"]["socket"], &closed[0]["fields"]["reason"]),
        (&json!(taylor.id), &json!("terminated"))
    );
    assert_eq!(jess.receive().await["event"], "pusher_internal:member_removed");
    let (_, metrics) = server.metrics().await;
    assert!(
        metrics.contains("reverb_connections_closed_total{app=\"app\",reason=\"terminated\"} 1\n"),
        "{metrics}"
    );
}

#[test]
fn counts_nothing_unless_it_serves_metrics() {
    let app = Arc::new(App::new(
        Settings::new("app", "key", SECRET),
        Arc::new(Node::new()),
        Log::default(),
    ));
    let (outbox, _inbox) = super::connection::Outbox::new();

    drop(app.open(outbox).unwrap());

    assert!(app.log.metrics.is_none());
    assert!(Log::default().measured().metrics.is_some());
}

#[tokio::test(start_paused = true)]
async fn prunes_a_connection_that_doesnt_answer_its_ping() {
    let (lines, _guard) = Lines::capture();
    let server = Server::start(|app| app.ping_interval = Duration::from_secs(1).into()).await;
    let mut browser = server.browser().await;

    assert_eq!(browser.receive().await["event"], "pusher:ping");
    assert_eq!(browser.receive().await["data"]["code"], 4201);
    assert_eq!(browser.closed().await, Some(4201));

    assert_eq!(lines.logged("Connection closed")[0]["fields"]["reason"], "pruned");
    let (_, metrics) = server.metrics().await;
    assert!(
        metrics.contains("reverb_connections_closed_total{app=\"app\",reason=\"pruned\"} 1\n"),
        "{metrics}"
    );
    assert!(
        metrics.contains("reverb_errors_total{app=\"app\",code=\"4201\"} 1\n"),
        "{metrics}"
    );
}

#[tokio::test(start_paused = true)]
async fn closes_a_connection_whose_write_times_out() {
    let (lines, _guard) = Lines::capture();
    let server = Server::start(|_| {}).await;
    let mut stalled = server.stalled_browser().await;
    stalled.subscribe("orders", None).await;

    // More than the stalled browser's socket takes, so the server's write to it has to wait...
    let data = "x".repeat(9000);
    for _ in 0..OUTBOX_CAPACITY - 1 {
        server
            .publish(json!({ "name": "Tick", "channel": "orders", "data": data }))
            .await;
    }
    tokio::time::sleep(WRITE_TIMEOUT * 2).await;

    let closed = &lines.logged("Connection closed")[0];
    assert_eq!(
        (&closed["level"], &closed["fields"]["reason"]),
        (&json!("DEBUG"), &json!("write_timeout"))
    );
    let (_, metrics) = server.metrics().await;
    assert!(
        metrics.contains("reverb_connections_closed_total{app=\"app\",reason=\"write_timeout\"} 1\n"),
        "{metrics}"
    );
}

#[tokio::test]
async fn serves_metrics_on_their_own_address_until_the_server_stops() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let (lines, _guard) = Lines::capture();
    let settings = Reverb {
        apps: vec![Settings::new("app", "key", SECRET)],
        ..Reverb::default()
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let metrics = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let metrics_address = metrics.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let stopped = async {
            let _ = stopped.await;
        };

        super::serve(
            listener,
            &settings,
            None,
            Some(metrics),
            None,
            Log::default(),
            Stop::on(stopped),
        )
        .await
    });
    let (socket, _) = tokio_tungstenite::connect_async(format!("ws://{address}/app/key?protocol=7"))
        .await
        .unwrap();
    let mut browser = Browser {
        socket,
        id: String::new(),
    };
    browser.receive().await;

    let get = async |address| {
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();

        response
    };
    let response = get(metrics_address).await;
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    assert!(response.contains("\nreverb_connections{app=\"app\"} 1\n"), "{response}");
    assert!(get(address).await.starts_with("HTTP/1.1 404"));

    stop.send(()).unwrap();
    browser.closed().await;
    server.await.unwrap().unwrap();
    assert!(TcpStream::connect(metrics_address).await.is_err());

    let started = &lines.logged("Reverb server started")[0];
    assert_eq!(
        (&started["level"], &started["fields"]["address"]),
        (&json!("DEBUG"), &json!(address.to_string()))
    );
    assert_eq!(lines.logged("Connection closed")[0]["fields"]["reason"], "drained");
    assert_eq!(lines.logged("Reverb server stopped").len(), 1);
}
