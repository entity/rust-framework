//! Servers of a cluster that fall behind, lose part of their connection to Redis, or are sent more than they
//! can use.

use std::time::Duration;

use serde_json::{Value, json};

use super::state::{added, member, members, prompt, removed, stored, stores};
use super::{Proxy, channel, event, redis};
use crate::reverb::tests::Server;

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_member_the_cluster_never_heard_of_still_leaves_for_everyone() {
    let channel = channel();
    let (first, second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );
    let mut watcher = second.subscriber("presence-room", Some(member(9))).await;
    let _elsewhere = second.subscriber("presence-room", Some(member(2))).await;

    // The first server couldn't ask the cluster about the channel for a moment, so it let two subscribers in
    // with what it knew, and announced them itself. One of them is a member on the other server too...
    let state = &first.shared.apps[0].relay().unwrap().state;
    state.set_sharing(false);
    let mut only_here = first.subscriber("presence-room", Some(member(1))).await;
    let mut also_there = first.subscriber("presence-room", Some(member(2))).await;
    state.set_sharing(true);
    first.publish(event("Joined", "presence-room")).await;
    assert_eq!(
        watcher.until("Joined").await,
        [added(member(2)), added(member(1)), added(member(2))]
    );

    // Redis doesn't know their connections when they leave. The member nobody else is leaves all the same, and
    // the one who's on the other server stays...
    also_there.socket.close(None).await.unwrap();
    only_here.socket.close(None).await.unwrap();
    let left = watcher.receive().await;
    assert_eq!(
        (left["event"].as_str().unwrap().to_owned(), left["data"].clone()),
        removed(1)
    );
    watcher.receives_nothing().await;
    let subscribed = second.browser().await.subscribe("presence-room", Some(member(7))).await;
    assert_eq!(
        members(&subscribed),
        json!({ "count": 3, "ids": [2, 7, 9], "hash": { "2": {}, "7": {}, "9": {} } })
    );
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_connection_that_subscribes_over_and_over_ends_up_as_it_stopped() {
    let channel = channel();
    let (first, second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );
    let users = format!("{channel}:presence:users:3:app:presence-room");
    let mut watcher = second.subscriber("presence-room", Some(member(9))).await;
    let mut browser = first.browser().await;
    let data = member(1).to_string();
    let subscribe = json!({
        "event": "pusher:subscribe",
        "data": {
            "channel": "presence-room",
            "auth": browser.auth("presence-room", Some(&data)),
            "channel_data": data,
        },
    });
    let unsubscribe = json!({ "event": "pusher:unsubscribe", "data": { "channel": "presence-room" } });

    // The server has many of the connection's changes waiting each time it gets to the channel, and only the
    // last one counts...
    for _ in 0..200 {
        browser.send(subscribe.clone()).await;
        browser.send(unsubscribe.clone()).await;
    }
    browser.send(subscribe).await;

    stores("HGET", &users, &["1"], Some("1:1".to_owned())).await;
    first.publish(event("Done", "presence-room")).await;
    let answers = browser.until("Done").await;
    let (answer, last) = answers
        .iter()
        .rfind(|(event, _)| event == "pusher_internal:subscription_succeeded")
        .unwrap();
    let mut ids = last["presence"]["ids"].as_array().unwrap().clone();
    ids.sort_by_key(Value::to_string);
    assert_eq!(
        (answer.as_str(), ids),
        ("pusher_internal:subscription_succeeded", vec![json!(1), json!(9)])
    );

    // The other servers heard the member join and leave in turn, and join last...
    second.publish(event("Last", "presence-room")).await;
    let mut heard = watcher.until("Last").await;
    heard.retain(|(event, _)| event != "Done");
    assert!(!heard.is_empty() && heard.len() % 2 == 1, "{heard:?}");
    for (turn, change) in heard.iter().enumerate() {
        let expected = if turn % 2 == 0 { added(member(1)) } else { removed(1) };
        assert_eq!(*change, expected, "{heard:?}");
    }
    assert_eq!(
        stored::<Option<String>>("HGET", &users, &["1"]).await,
        Some("1:1".to_owned())
    );
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn subscribers_that_missed_a_member_receive_the_channels_members_again() {
    let channel = channel();
    let server = Server::node(&redis(), &channel).await;
    let mut watcher = server.subscriber("presence-room", Some(member(9))).await;
    let mut bystander = server.subscriber("orders", None).await;

    // A member joined on another server, and this one had no room for the message that said so...
    let room = "3:app:presence-room";
    stored::<i64>(
        "HSET",
        &format!("{channel}:presence:roster:{room}"),
        &["7", r#"{"user_id":7,"user_info":{"name":"Taylor"}}"#],
    )
    .await;
    stored::<i64>("HSET", &format!("{channel}:presence:users:{room}"), &["7", "1:7"]).await;
    let app = &server.shared.apps[0];
    app.members_missed("presence-room");
    app.members_missed("presence-room");

    // Its subscribers receive the cluster's members as a subscription's answer carries them, which Pusher clients
    // replace their member list with, and stay connected...
    let again = watcher.receive().await;
    assert_eq!(again["channel"], "presence-room");
    assert_eq!(
        members(&again),
        json!({ "count": 2, "ids": [7, 9], "hash": { "7": { "name": "Taylor" }, "9": {} } })
    );
    server.metric_reaches("reverb_scaling_members_resent_total", 1).await;
    for browser in [&mut watcher, &mut bystander] {
        browser.send(json!({ "event": "pusher:ping" })).await;
        assert_eq!(browser.receive().await["event"], "pusher:pong");
    }
    assert_eq!(server.metric("reverb_connections").await, 2);
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_server_that_isnt_subscribed_no_longer_counts_as_one_that_runs() {
    let channel = channel();
    let nodes = format!("{channel}:nodes");
    let proxy = Proxy::start().await;
    // Only the server's subscription goes through the proxy, so the server still reaches Redis without it...
    let mut unsubscribing = prompt(&redis(), &channel);
    unsubscribing.client = ::redis::Client::open(proxy.url.as_str()).unwrap();
    unsubscribing.timing.node_ttl = Duration::from_millis(300);
    let deaf = Server::sharing_through(unsubscribing, |_| {}).await;
    let mut cleaning = prompt(&redis(), &channel);
    cleaning.timing.grace = Duration::ZERO;
    let other = Server::sharing_through(cleaning, |_| {}).await;
    let mut watcher = other.subscriber("presence-room", Some(member(9))).await;
    let _member = deaf.subscriber("presence-room", Some(member(1))).await;
    other.publish(event("Ready", "presence-room")).await;
    assert_eq!(watcher.until("Ready").await, [added(member(1))]);
    stores("ZCARD", &nodes, &[], 2).await;

    // The server loses its subscription and can't get it back, so it hears nothing of the cluster. It stops
    // pushing its deadline back, and the other server removes its members once the deadline has passed...
    proxy.drop_connections(true);
    deaf.subscribed(false).await;
    let left = watcher.receive().await;
    assert_eq!(
        (left["event"].as_str().unwrap().to_owned(), left["data"].clone()),
        removed(1)
    );
    stores("ZCARD", &nodes, &[], 1).await;

    // Once it's subscribed again it takes its place back, and sends its members again...
    proxy.drop_connections(false);
    deaf.sharing(true).await;
    let back = watcher.receive().await;
    assert_eq!(
        (back["event"].as_str().unwrap().to_owned(), back["data"].clone()),
        added(member(1))
    );
    stores("ZCARD", &nodes, &[], 2).await;
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn the_subscribers_of_a_public_cache_channel_are_answered_together() {
    let channel = channel();
    let (first, second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );
    first.publish(event("Priced", "cache-prices")).await;
    stores("EXISTS", &format!("{channel}:cache:3:app:cache-prices"), &[], 1).await;
    let mut member = second.browser().await;

    // Many browsers subscribe at once, to a channel with an event and to one without...
    let mut browsers = Vec::new();
    for _ in 0..40 {
        browsers.push(second.browser().await);
    }
    for (place, browser) in browsers.iter_mut().enumerate() {
        let name = if place % 2 == 0 { "cache-prices" } else { "cache-news" };
        browser
            .send(json!({ "event": "pusher:subscribe", "data": { "channel": name } }))
            .await;
    }
    // and a presence channel's subscriber waits for none of them...
    let subscribed = member.subscribe("presence-room", Some(super::state::member(1))).await;
    assert_eq!(members(&subscribed)["count"], 1);

    for (place, browser) in browsers.iter_mut().enumerate() {
        assert_eq!(
            browser.receive().await["event"],
            "pusher_internal:subscription_succeeded"
        );
        let replayed = browser.receive().await;
        let expected = if place % 2 == 0 { "Priced" } else { "pusher:cache_miss" };
        assert_eq!(replayed["event"], expected, "{replayed}");
    }
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_member_let_in_without_the_cluster_keeps_their_place_while_their_server_stops() {
    let channel = channel();
    let unhurried = |url: &str| {
        let mut redis = prompt(url, &channel);
        redis.timing.node_ttl = Duration::from_secs(60);
        redis.timing.grace = Duration::from_secs(60);

        redis
    };
    let (mut first, second) = (
        Server::sharing_through(unhurried(&redis()), |_| {}).await,
        Server::sharing_through(unhurried(&redis()), |_| {}).await,
    );
    let users = format!("{channel}:presence:users:3:app:presence-room");
    let mut watcher = second.subscriber("presence-room", Some(member(9))).await;

    // The first server let a member in with what it knew itself, and has sent the cluster its members since...
    let state = &first.shared.apps[0].relay().unwrap().state;
    state.set_sharing(false);
    let mut moving = first.subscriber("presence-room", Some(member(1))).await;
    state.set_sharing(true);
    state.repair("app", "presence-room", crate::reverb::state::Repair::SYNC);
    stores("HGET", &users, &["1"], Some("1:1".to_owned())).await;
    second.publish(event("Ready", "presence-room")).await;
    watcher.until("Ready").await;

    // The cluster knows the member's connection by now, so it keeps their place until the server has left, as
    // it does for the members it let in itself. The member connects to the other server meanwhile...
    first.terminate();
    moving.drained().await;
    let mut moved = second.browser().await;
    let subscribed = moved.subscribe("presence-room", Some(member(1))).await;
    assert_eq!(
        members(&subscribed),
        json!({ "count": 2, "ids": [1, 9], "hash": { "1": {}, "9": {} } })
    );
    first.stopped(Duration::from_secs(4)).await;

    stores("HGET", &users, &["1"], Some("1:1".to_owned())).await;
    second.publish(event("Last", "presence-room")).await;
    assert_eq!(watcher.until("Last").await, []);
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_server_restarts_on_a_request_made_since_it_started_however_late_it_reads_it() {
    let channel = channel();
    // The server can't reach Redis when it starts, so it reads nothing yet...
    let proxy = Proxy::start().await;
    proxy.drop_connections(true);
    let mut unreachable = super::connecting(
        crate::config::redis::ConnectionConfig::new(proxy.url.as_str()),
        &channel,
        Duration::from_secs(2),
    );
    unreachable.timing.heartbeat = Duration::from_millis(50);
    let mut server = Server::scaled(|_| {}, Some(unreachable)).await;
    let mut browser = server.browser().await;
    tokio::time::sleep(Duration::from_millis(20)).await;

    // Meanwhile the servers are told to restart, which this one neither hears nor reads...
    assert_eq!(super::scaling(&redis(), &channel).restart(0).await.unwrap(), 0);
    browser.send(json!({ "event": "pusher:ping" })).await;
    assert_eq!(browser.receive().await["event"], "pusher:pong");

    // The first request it reads was made after it started, so it's for this server too...
    proxy.drop_connections(false);
    browser.drained().await;
    server.stopped(Duration::from_secs(4)).await;
    assert_eq!(server.metric("reverb_restart_signals_total").await, 1);
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_server_that_isnt_subscribed_sends_its_members_again_without_waiting_for_a_mark() {
    let channel = channel();
    let server = Server::node(&redis(), &channel).await;
    let mut watcher = server.subscriber("presence-room", Some(member(9))).await;
    let mut wire = super::Wire::open(&channel).await;
    let room = "3:app:presence-room";
    stored::<i64>(
        "HSET",
        &format!("{channel}:presence:roster:{room}"),
        &["7", r#"{"user_id":7}"#],
    )
    .await;
    stored::<i64>("HSET", &format!("{channel}:presence:users:{room}"), &["7", "1:7"]).await;

    // The server loses its subscription. The mark of the members it reads would never reach it, so it asks Redis
    // for none, and its subscribers don't wait for one: they receive the members the server knows itself, as
    // they do for as long as it hears nothing of the cluster...
    server.shared.subscribed.send_replace(Some(false));
    server.sharing(false).await;
    server.shared.apps[0].members_missed("presence-room");

    let again = watcher.receive().await;
    assert_eq!(members(&again), json!({ "count": 1, "ids": [9], "hash": { "9": {} } }));
    wire.publish(r#"{"type":"done"}"#).await;
    loop {
        let message = wire.next().await;
        assert!(!message.contains("members_read"), "{message}");
        if message.contains(r#""type":"done""#) {
            break;
        }
    }
}
