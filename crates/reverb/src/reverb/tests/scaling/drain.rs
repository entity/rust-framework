//! Servers of a cluster that stop, or are told to restart, without losing what they owe the others.

use std::time::Duration;

use serde_json::{Value, json};

use super::state::{member, members, prompt, removed, stored, stores};
use super::{channel, event, redis, scaling};
use crate::reverb::scaling::Redis;
use crate::reverb::tests::{Lines, Server};

const WINDOW: Duration = Duration::from_secs(4);

/// A connection whose server reaches Redis every 50 milliseconds, and never cleans up after another server, so
/// what a stopped server leaves behind stays there.
fn patient(url: &str, channel: &str) -> Redis {
    let mut redis = prompt(url, channel);
    redis.timing.node_ttl = Duration::from_secs(60);
    redis.timing.grace = Duration::from_secs(60);

    redis
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_server_that_stops_publishes_what_it_still_has_queued() {
    let channel = channel();
    let (mut first, second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );
    let mut far = second.subscriber("orders", None).await;

    // More than the server publishes in a few round trips, and it's told to stop right behind them...
    for tick in 0..2000 {
        first
            .publish(json!({ "name": "Tick", "channel": "orders", "data": tick.to_string() }))
            .await;
    }
    first.terminate();
    first.stopped(WINDOW).await;

    for tick in 0..2000 {
        assert_eq!(far.receive().await["data"], tick);
    }
    assert_eq!(first.metric("reverb_scaling_published_total").await, 2000);
    assert_eq!(first.metric("reverb_scaling_publish_failures_total").await, 0);
    assert!(first.metric("reverb_scaling_flushed_total").await > 0);
    assert_eq!(first.metric("reverb_scaling_deregistered").await, 1);
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_server_that_stops_leaves_its_cluster_without_waiting_for_its_deadline() {
    let (lines, _guard) = Lines::capture();
    let channel = channel();
    let limited = |app: &mut crate::config::reverb::App| app.max_connections = Some(4);
    let (mut first, second) = (
        Server::sharing_through(patient(&redis(), &channel), limited).await,
        Server::sharing_through(patient(&redis(), &channel), limited).await,
    );
    let users = format!("{channel}:presence:users:3:app:presence-room");
    let mut watcher = second.subscriber("presence-room", Some(member(9))).await;
    // One member is only on the server that stops, and another is on the other server too...
    let mut gone = [
        first.subscriber("presence-room", Some(member(1))).await,
        first.subscriber("presence-room", Some(member(2))).await,
    ];
    let _stays = second.subscriber("presence-room", Some(member(2))).await;
    stores("HGET", &users, &["2"], Some("2:2".to_owned())).await;
    stores("ZCARD", &format!("{channel}:nodes"), &[], 2).await;
    second.publish(event("Ready", "presence-room")).await;
    watcher.until("Ready").await;

    // The cluster is at its limit while the first server holds its connections...
    second.metric_reaches("reverb_scaling_connections_elsewhere", 2).await;
    let mut refused = second.connect("key").await;
    assert_eq!(refused.receive().await["data"]["code"], 4004);

    first.terminate();
    for browser in &mut gone {
        browser.drained().await;
    }
    first.stopped(WINDOW).await;

    // Nothing of the server is left by the time it has stopped, long before its deadline passes...
    assert_eq!(stored::<i64>("ZCARD", &format!("{channel}:nodes"), &[]).await, 1);
    assert_eq!(
        stored::<i64>("HLEN", &format!("{channel}:connections:app"), &[]).await,
        1
    );
    assert_eq!(stored::<i64>("HLEN", &users, &[]).await, 2);
    assert_eq!(
        stored::<Option<String>>("HGET", &users, &["2"]).await,
        Some("1:2".to_owned())
    );
    assert_eq!(first.metric("reverb_scaling_deregistered").await, 1);
    let left = &lines.logged("Reverb closed its connections and left its cluster")[0];
    assert_eq!(
        (
            &left["fields"]["drained"],
            &left["fields"]["remaining"],
            &left["fields"]["deregistered"]
        ),
        (&json!(2), &json!(0), &json!(true))
    );

    // Its connections no longer count towards the limit, from the other server's next heartbeat on...
    second.metric_reaches("reverb_scaling_connections_elsewhere", 0).await;
    // The member who was only there left once, and the one who's on the other server too never did...
    second.publish(event("Last", "presence-room")).await;
    assert_eq!(watcher.until("Last").await, [removed(1)]);
    let mut joining = second.browser().await;
    let subscribed = joining.subscribe("presence-room", Some(member(7))).await;
    assert_eq!(
        members(&subscribed),
        json!({ "count": 3, "ids": [2, 7, 9], "hash": { "2": {}, "7": {}, "9": {} } })
    );
    assert_eq!(second.metric("reverb_scaling_servers_reaped_total").await, 0);
    // That subscriber took one of the two places the server freed, and this one takes the other...
    second.browser().await;
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_member_who_reconnects_to_another_server_while_theirs_stops_never_leaves() {
    let channel = channel();
    let (mut first, second) = (
        Server::sharing_through(patient(&redis(), &channel), |_| {}).await,
        Server::sharing_through(patient(&redis(), &channel), |_| {}).await,
    );
    let users = format!("{channel}:presence:users:3:app:presence-room");
    let mut watcher = second.subscriber("presence-room", Some(member(9))).await;
    let mut moving = first.subscriber("presence-room", Some(member(1))).await;
    let mut closing = first.subscriber("presence-room", Some(member(2))).await;
    second.publish(event("Ready", "presence-room")).await;
    watcher.until("Ready").await;

    // One browser connects to the other server as soon as it's told to, as Pusher clients do, and the other
    // doesn't come back...
    first.terminate();
    moving.drained().await;
    let mut moved = second.browser().await;
    let subscribed = moved.subscribe("presence-room", Some(member(1))).await;
    assert_eq!(
        members(&subscribed),
        json!({ "count": 3, "ids": [1, 2, 9], "hash": { "1": {}, "2": {}, "9": {} } })
    );
    closing.drained().await;
    first.stopped(WINDOW).await;

    stores("HGET", &users, &["1"], Some("1:1".to_owned())).await;
    assert_eq!(stored::<i64>("HLEN", &users, &[]).await, 2);
    second.publish(event("Last", "presence-room")).await;
    assert_eq!(watcher.until("Last").await, [removed(2)]);
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_request_to_restart_stops_every_server_on_the_scaling_channel() {
    let (lines, _guard) = Lines::capture();
    let channel = channel();
    let (mut first, mut second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );
    let (mut near, mut far) = (first.browser().await, second.browser().await);

    // What `reverb:restart` does with scaling on, which both servers hear...
    assert_eq!(scaling(&redis(), &channel).restart(0).await.unwrap(), 2);

    near.drained().await;
    far.drained().await;
    first.stopped(WINDOW).await;
    second.stopped(WINDOW).await;
    assert_eq!(lines.logged("Reverb was told to restart").len(), 2);
    assert_eq!(first.metric("reverb_restart_signals_total").await, 1);
    let request: Value =
        serde_json::from_str(&stored::<String>("GET", &format!("{channel}:restart"), &[]).await).unwrap();
    assert_eq!(request["spread"], 0);
    assert!(
        request["at"].as_u64().is_some_and(|at| at > 1_700_000_000_000),
        "{request}"
    );
    // Redis keeps the request for an hour, for the servers that weren't subscribed...
    let kept = stored::<i64>("PTTL", &format!("{channel}:restart"), &[]).await;
    assert!((3_500_000..=3_600_000).contains(&kept), "{kept}");
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_server_that_missed_a_request_to_restart_reads_it_with_its_heartbeat() {
    let channel = channel();
    let key = format!("{channel}:restart");

    // A request made before the server started isn't for this server...
    assert_eq!(scaling(&redis(), &channel).restart(0).await.unwrap(), 0);
    let mut server = Server::sharing_through(prompt(&redis(), &channel), |_| {}).await;
    let mut browser = server.browser().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!server.running.is_finished());
    browser.send(json!({ "event": "pusher:ping" })).await;
    assert_eq!(browser.receive().await["event"], "pusher:pong");

    // One that's made while the server isn't listening is, which only its key tells the server...
    stored::<String>("SET", &key, &[r#"{"at":1,"spread":0}"#]).await;
    browser.drained().await;
    server.stopped(WINDOW).await;
    assert_eq!(server.metric("reverb_restart_signals_total").await, 1);
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_browser_misses_no_event_while_the_servers_restart_one_at_a_time() {
    let channel = channel();
    let (mut first, mut second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );
    let tick = |tick: u64| json!({ "name": "Tick", "channel": "orders", "data": tick.to_string() });
    let mut received = Vec::new();

    // The browser starts on the first server, and each batch of events is published through the other one...
    let mut browser = first.subscriber("orders", None).await;
    for at in 0..5 {
        second.publish(tick(at)).await;
    }
    for _ in 0..5 {
        received.push(browser.receive().await);
    }
    // The first server restarts, and the browser connects to the second as soon as it's told to. Events that reach
    // a server after it told the browser so, and before the browser has subscribed again, are the only ones a
    // browser can miss...
    first.terminate();
    received.extend(browser.drained().await);
    let mut browser = second.subscriber("orders", None).await;
    first.stopped(WINDOW).await;
    let first = Server::node(&redis(), &channel).await;
    for at in 5..10 {
        first.publish(tick(at)).await;
    }
    for _ in 5..10 {
        received.push(browser.receive().await);
    }
    // Then the second server restarts, and the browser connects to the one that replaced the first...
    second.terminate();
    received.extend(browser.drained().await);
    let mut browser = first.subscriber("orders", None).await;
    second.stopped(WINDOW).await;
    for at in 10..15 {
        first.publish(tick(at)).await;
    }
    for _ in 10..15 {
        received.push(browser.receive().await);
    }
    browser.receives_nothing().await;

    let ticks: Vec<u64> = received.iter().map(|event| event["data"].as_u64().unwrap()).collect();
    assert_eq!(ticks, (0..15).collect::<Vec<_>>());
}
