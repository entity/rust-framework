//! A server that stops, or is told to restart, and hands its connections over.

use std::time::Duration;

use serde_json::json;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;

use super::{Browser, Lines, SECRET, Server};
use crate::config::reverb::{App as Settings, Reverb};
use crate::reverb::connection::OUTBOX_CAPACITY;
use crate::reverb::scaling::Restart;
use crate::reverb::{Log, Stop, serve};

#[tokio::test(start_paused = true)]
async fn a_server_that_stops_tells_its_connections_to_connect_again_one_after_another() {
    let (lines, _guard) = Lines::capture();
    let window = Duration::from_secs(2);
    let mut server = Server::stopping_within(window, |_| {}, None).await;
    let mut browsers = Vec::new();
    for _ in 0..40 {
        let mut browser = server.browser().await;
        browser.subscribe("orders", None).await;
        browsers.push(browser);
    }
    // An event that's on its way when the server stops still arrives first...
    server
        .publish(json!({ "name": "OrderShipped", "channel": "orders", "data": "{}" }))
        .await;

    let started = Instant::now();
    server.terminate();
    let turns = browsers.into_iter().map(|mut browser| {
        tokio::spawn(async move {
            let received = browser.drained().await;
            assert_eq!(received.len(), 1, "{received:?}");
            assert_eq!(received[0]["event"], "OrderShipped");

            started.elapsed()
        })
    });
    let turns: Vec<_> = turns.collect();

    // The server takes no new connections or requests from the moment it stops, while most connections wait...
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(TcpStream::connect(server.address).await.is_err());
    let (_, metrics) = server.metrics().await;
    assert!(metrics.contains("\nreverb_draining 1\n"), "{metrics}");
    assert!(metrics.contains("\nreverb_connections{app=\"app\"} 39\n"), "{metrics}");

    let mut closed = Vec::new();
    for turn in turns {
        closed.push(turn.await.unwrap());
    }
    closed.sort();
    // One connection every ten milliseconds, so the forty of them take 390 milliseconds of the window...
    assert!(closed[0] < Duration::from_millis(10), "{closed:?}");
    assert!(closed[39] >= Duration::from_millis(390), "{closed:?}");
    assert!(closed[39] < Duration::from_millis(500), "{closed:?}");
    for (place, pair) in closed.windows(2).enumerate() {
        assert!(pair[1] - pair[0] <= Duration::from_millis(20), "{place}: {closed:?}");
    }
    server.stopped(window).await;
    assert!(started.elapsed() < Duration::from_millis(500));

    let (_, metrics) = server.metrics().await;
    assert!(
        metrics.contains("reverb_connections_closed_total{app=\"app\",reason=\"drained\"} 40\n"),
        "{metrics}"
    );
    assert!(
        metrics.contains("reverb_errors_total{app=\"app\",code=\"4200\"} 0\n"),
        "{metrics}"
    );
    assert!(metrics.contains("\nreverb_connections{app=\"app\"} 0\n"), "{metrics}");
    let stopping = &lines.logged("Reverb is stopping, and telling its connections to connect again")[0];
    assert_eq!(
        (
            &stopping["level"],
            &stopping["fields"]["connections"],
            &stopping["fields"]["timeout"]
        ),
        (&json!("INFO"), &json!(40), &json!(2))
    );
    let closed = &lines.logged("Reverb closed its connections")[0];
    assert_eq!(
        (&closed["fields"]["drained"], &closed["fields"]["remaining"]),
        (&json!(40), &json!(0))
    );
    assert_eq!(lines.logged("Connection closed").len(), 40);
    assert!(
        lines
            .logged("Connection closed")
            .iter()
            .all(|line| line["fields"]["reason"] == "drained")
    );
}

#[tokio::test(start_paused = true)]
async fn a_server_stops_within_its_window_whatever_its_connections_do() {
    let (lines, _guard) = Lines::capture();
    let window = Duration::from_secs(2);
    let mut server = Server::stopping_within(window, |_| {}, None).await;
    let mut stalled = server.stalled_browser().await;
    stalled.subscribe("orders", None).await;
    let mut reading = server.browser().await;
    // More than the stalled browser's socket takes, so the server can't write it anything more...
    let data = "x".repeat(9000);
    for _ in 0..OUTBOX_CAPACITY - 1 {
        server
            .publish(json!({ "name": "Tick", "channel": "orders", "data": data }))
            .await;
    }

    let started = Instant::now();
    server.terminate();
    reading.drained().await;
    server.stopped(window + Duration::from_millis(100)).await;

    assert!(started.elapsed() >= window, "{:?}", started.elapsed());
    let closed = &lines.logged("Reverb closed its connections")[0];
    assert_eq!(
        (&closed["fields"]["drained"], &closed["fields"]["remaining"]),
        (&json!(1), &json!(1))
    );
}

#[tokio::test(start_paused = true)]
async fn a_server_with_no_time_to_stop_closes_its_connections_at_once() {
    let mut server = Server::stopping_within(Duration::ZERO, |_| {}, None).await;
    let mut browsers = [server.browser().await, server.browser().await];

    let started = Instant::now();
    server.terminate();
    for browser in &mut browsers {
        browser.drained().await;
    }
    server.stopped(Duration::from_millis(100)).await;
    assert!(started.elapsed() < Duration::from_millis(100));
}

/// A server on its own, which a request to restart reaches through `restart`.
async fn restarting(
    restart: tokio::sync::oneshot::Receiver<Restart>,
) -> (
    std::net::SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let settings = Reverb {
        apps: vec![Settings::new("app", "key", SECRET)],
        ..Reverb::default()
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let stop_on = Stop {
        signal: async {
            if stopped.await.is_err() {
                std::future::pending::<()>().await;
            }
        },
        restart: async {
            match restart.await {
                Ok(restart) => restart,
                Err(_) => std::future::pending().await,
            }
        },
        again: Box::pin(std::future::pending()),
    };
    let server =
        tokio::spawn(async move { serve(listener, &settings, None, None, None, Log::default(), stop_on).await });

    (address, stop, server)
}

async fn connect(address: std::net::SocketAddr) -> Browser {
    let (socket, _) = tokio_tungstenite::connect_async(format!("ws://{address}/app/key?protocol=7"))
        .await
        .unwrap();
    let mut browser = Browser {
        socket,
        id: String::new(),
    };
    browser.receive().await;

    browser
}

#[tokio::test(start_paused = true)]
async fn a_server_thats_told_to_restart_hands_its_connections_over_and_stops() {
    let (lines, _guard) = Lines::capture();
    let (restart, restarted) = tokio::sync::oneshot::channel();
    let (address, _stop, server) = restarting(restarted).await;
    let mut browser = connect(address).await;

    restart.send(Restart { at: 1, spread: 0 }).unwrap();
    browser.drained().await;
    tokio::time::timeout(Duration::from_secs(4), server)
        .await
        .expect("the server stops within its window")
        .unwrap()
        .unwrap();

    let told = &lines.logged("Reverb was told to restart")[0];
    assert_eq!(
        (&told["level"], &told["fields"]["delay_ms"]),
        (&json!("INFO"), &json!(0))
    );
    assert_eq!(lines.logged("Connection closed")[0]["fields"]["reason"], "drained");
}

#[tokio::test(start_paused = true)]
async fn a_server_waits_a_time_of_its_own_before_it_restarts_unless_its_told_to_stop() {
    let (lines, _guard) = Lines::capture();
    let request = Restart { at: 1, spread: 30 };
    for _ in 0..64 {
        assert!(request.delay() <= Duration::from_secs(30));
    }
    assert!((0..64).any(|_| request.delay() != request.delay()));
    assert_eq!(Restart { at: 1, spread: 0 }.delay(), Duration::ZERO);

    // The server restarts within its wait and its window...
    let (restart, restarted) = tokio::sync::oneshot::channel();
    let (address, _stop, server) = restarting(restarted).await;
    let mut browser = connect(address).await;
    let started = Instant::now();
    restart.send(request).unwrap();
    while lines.logged("Reverb was told to restart").is_empty() {
        tokio::task::yield_now().await;
    }
    let delay = lines.logged("Reverb was told to restart")[0]["fields"]["delay_ms"]
        .as_u64()
        .unwrap();
    assert!(delay <= 30_000, "{delay}");
    // The server serves as usual until then...
    if delay >= 10 {
        tokio::time::sleep(Duration::from_millis(delay - 1)).await;
        browser.send(json!({ "event": "pusher:ping" })).await;
        assert_eq!(browser.receive().await["event"], "pusher:pong");
    }
    browser.drained().await;
    server.await.unwrap().unwrap();
    assert!(started.elapsed() >= Duration::from_millis(delay));
    assert!(started.elapsed() < Duration::from_millis(delay) + Duration::from_secs(4));

    // and a server that's told to stop meanwhile doesn't wait any longer...
    let (restart, restarted) = tokio::sync::oneshot::channel();
    let (address, stop, server) = restarting(restarted).await;
    let mut browser = connect(address).await;
    restart.send(Restart { at: 2, spread: 3600 }).unwrap();
    while lines.logged("Reverb was told to restart").len() < 2 {
        tokio::task::yield_now().await;
    }
    let delay = lines.logged("Reverb was told to restart")[1]["fields"]["delay_ms"]
        .as_u64()
        .unwrap();
    let started = Instant::now();
    stop.send(()).unwrap();
    browser.drained().await;
    server.await.unwrap().unwrap();
    // The one wait in sixty thousand that would have ended by now proves nothing either way...
    assert!(delay < 60 || started.elapsed() < Duration::from_secs(4));
}

/// The status and body of `GET /up`, which a load balancer checks.
async fn health(server: &Server) -> (u16, serde_json::Value) {
    use tower::ServiceExt as _;

    let request = axum::http::Request::get("/up").body(axum::body::Body::empty()).unwrap();
    let response = server.router.clone().oneshot(request).await.unwrap();
    let status = response.status().as_u16();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();

    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test(start_paused = true)]
async fn a_server_thats_told_to_stop_fails_its_health_check_and_serves_until_its_delay_has_passed() {
    let (lines, _guard) = Lines::capture();
    let (delay, window) = (Duration::from_secs(10), Duration::from_secs(2));
    let mut server = Server::stopping_after(delay, window).await;
    let mut browser = server.browser().await;
    browser.subscribe("orders", None).await;
    assert_eq!(health(&server).await, (200, json!({ "health": "OK" })));

    let started = Instant::now();
    server.terminate();
    tokio::time::sleep(Duration::from_secs(1)).await;

    // A load balancer that checks the server's health takes it out, while the server refuses nothing the
    // balancer still sends it: connections, the events the application publishes, and the browsers it has...
    assert_eq!(health(&server).await, (503, json!({ "health": "STOPPING" })));
    let mut late = server.browser().await;
    let (status, _) = server
        .publish(json!({ "name": "OrderShipped", "channel": "orders", "data": "{}" }))
        .await;
    assert_eq!(status, 200);
    assert_eq!(browser.receive().await["event"], "OrderShipped");
    let (_, metrics) = server.metrics().await;
    assert!(metrics.contains("\nreverb_draining 0\n"), "{metrics}");
    tokio::time::sleep(delay - Duration::from_secs(2)).await;
    late.send(json!({ "event": "pusher:ping" })).await;
    assert_eq!(late.receive().await["event"], "pusher:pong");
    assert!(started.elapsed() < delay);

    // Once the delay has passed the server stops as it does without one, within its window...
    browser.drained().await;
    late.drained().await;
    server.stopped(window + Duration::from_secs(2)).await;
    assert!(started.elapsed() >= delay, "{:?}", started.elapsed());
    assert!(started.elapsed() < delay + window, "{:?}", started.elapsed());
    assert!(TcpStream::connect(server.address).await.is_err());

    let told = &lines.logged("Reverb was told to stop, and fails its health check until it does")[0];
    assert_eq!((&told["level"], &told["fields"]["delay"]), (&json!("INFO"), &json!(10)));
    assert_eq!(
        lines
            .logged("Reverb is stopping, and telling its connections to connect again")
            .len(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn a_server_thats_told_to_stop_twice_doesnt_wait_for_its_delay() {
    let (delay, window) = (Duration::from_secs(60), Duration::from_secs(2));
    let mut server = Server::stopping_after(delay, window).await;
    let mut browser = server.browser().await;

    let started = Instant::now();
    server.terminate();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(health(&server).await.0, 503);
    browser.send(json!({ "event": "pusher:ping" })).await;
    assert_eq!(browser.receive().await["event"], "pusher:pong");

    // Whoever asks a second time, as with another Ctrl+C, doesn't want to wait the rest of the minute...
    server.terminate();
    browser.drained().await;
    server.stopped(window).await;
    assert!(
        started.elapsed() < Duration::from_secs(5) + window,
        "{:?}",
        started.elapsed()
    );
}
