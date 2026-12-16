//! Servers that keep their presence members, cached events, and connection counts together in Redis.

use std::time::Duration;

use ::redis::FromRedisValue;
use axum::http::StatusCode;
use serde_json::{Value, json};

use super::{Proxy, channel, connecting, event, logged, redis, scaling};
use crate::config::redis::ConnectionConfig;
use crate::config::reverb::App as Settings;
use crate::reverb::scaling::Redis;
use crate::reverb::tests::{Browser, Server};

/// A connection whose server reaches Redis every 50 milliseconds, so the servers of a test hear of each other soon.
pub(super) fn prompt(url: &str, channel: &str) -> Redis {
    let mut redis = scaling(url, channel);
    redis.timing.heartbeat = Duration::from_millis(50);

    redis
}

impl Server {
    /// A server that shares its state through `redis`.
    pub(super) async fn sharing_through(redis: Redis, configure: impl FnOnce(&mut Settings)) -> Self {
        let server = Self::scaled(configure, Some(redis)).await;
        server.sharing(true).await;

        server
    }
}

/// The reply to a command, from the Redis server itself.
pub(super) async fn stored<T: FromRedisValue>(command: &str, key: &str, arguments: &[&str]) -> T {
    let client = ::redis::Client::open(redis()).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();

    ::redis::cmd(command)
        .arg(key)
        .arg(arguments)
        .query_async(&mut connection)
        .await
        .unwrap()
}

/// Waits until the Redis server replies `expected` to a command, which a task of a server may still be about to
/// cause.
pub(super) async fn stores<T: FromRedisValue + PartialEq + std::fmt::Debug>(
    command: &str,
    key: &str,
    arguments: &[&str],
    expected: T,
) {
    let reached = async {
        while stored::<T>(command, key, arguments).await != expected {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    if tokio::time::timeout(Duration::from_secs(5), reached).await.is_err() {
        panic!(
            "`{command} {key}` is {:?}, not {expected:?}",
            stored::<T>(command, key, arguments).await
        );
    }
}

pub(super) fn member(id: u64) -> Value {
    json!({ "user_id": id })
}

/// The member list in the answer to a presence subscription, with its IDs in order.
pub(super) fn members(subscribed: &Value) -> Value {
    assert_eq!(subscribed["event"], "pusher_internal:subscription_succeeded");
    let mut presence = subscribed["data"]["presence"].clone();
    presence["ids"].as_array_mut().unwrap().sort_by_key(|id| id.to_string());

    presence
}

impl Browser {
    /// The `(event, data)` of each message up to the event `last`, which the test published to mark this point.
    pub(super) async fn until(&mut self, last: &str) -> Vec<(String, Value)> {
        let mut received = Vec::new();
        loop {
            let message = self.receive().await;
            if message["event"] == last {
                return received;
            }
            received.push((message["event"].as_str().unwrap().to_owned(), message["data"].clone()));
        }
    }
}

pub(super) fn added(member: Value) -> (String, Value) {
    ("pusher_internal:member_added".to_owned(), member)
}

pub(super) fn removed(id: u64) -> (String, Value) {
    ("pusher_internal:member_removed".to_owned(), json!({ "user_id": id }))
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_user_on_two_servers_joins_once_and_leaves_with_their_last_connection() {
    let channel = channel();
    let (first, second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );
    let users = format!("{channel}:presence:users:3:app:presence-room");
    let mut watcher = first.subscriber("presence-room", Some(member(9))).await;

    let mut near = first.browser().await;
    let taylor = json!({ "user_id": 1, "user_info": { "name": "Taylor" } });
    let subscribed = near.subscribe("presence-room", Some(taylor.clone())).await;
    assert_eq!(
        members(&subscribed),
        json!({ "count": 2, "ids": [1, 9], "hash": { "1": { "name": "Taylor" }, "9": {} } })
    );
    // The same user on the other server is no new member, and the member list there has every server's members...
    let mut far = second.browser().await;
    let subscribed = far
        .subscribe(
            "presence-room",
            Some(json!({ "user_id": 1, "user_info": { "name": "Other tab" } })),
        )
        .await;
    assert_eq!(
        members(&subscribed),
        json!({ "count": 2, "ids": [1, 9], "hash": { "1": { "name": "Taylor" }, "9": {} } })
    );
    stores("HGET", &users, &["1"], Some("2:1".to_owned())).await;
    second.publish(event("Joined", "presence-room")).await;
    assert_eq!(watcher.until("Joined").await, [added(taylor)]);

    // The user stays a member until their last connection leaves, whichever server it's on...
    near.socket.close(None).await.unwrap();
    stores("HGET", &users, &["1"], Some("1:1".to_owned())).await;
    first.publish(event("StillHere", "presence-room")).await;
    assert_eq!(watcher.until("StillHere").await, []);
    assert_eq!(far.until("StillHere").await, [("Joined".to_owned(), json!({}))]);

    far.send(json!({ "event": "pusher:unsubscribe", "data": { "channel": "presence-room" } }))
        .await;
    stores("HGET", &users, &["1"], None::<String>).await;
    first.publish(event("Gone", "presence-room")).await;
    assert_eq!(watcher.until("Gone").await, [removed(1)]);

    // Redis keeps nothing of a channel whose members have all left...
    watcher.socket.close(None).await.unwrap();
    stores("EXISTS", &users, &[], 0).await;
    for key in [
        format!("{channel}:presence:roster:3:app:presence-room"),
        format!(
            "{channel}:presence:node:{}:3:app:presence-room",
            watcher.id.split_once('.').unwrap().0
        ),
        format!("{channel}:node:{}:presence", watcher.id.split_once('.').unwrap().0),
    ] {
        stores("EXISTS", &key, &[], 0).await;
    }
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn the_members_of_a_server_that_stopped_are_removed_once_by_the_others() {
    let channel = channel();
    // The server that stops counts as stopped a second after its last heartbeat...
    let mut stopping = prompt(&redis(), &channel);
    stopping.timing.heartbeat = Duration::from_millis(100);
    stopping.timing.node_ttl = Duration::from_secs(1);
    let stopped = Server::sharing_through(stopping, |_| {}).await;
    let surviving = || {
        let mut redis = prompt(&redis(), &channel);
        redis.timing.grace = Duration::ZERO;

        redis
    };
    let (second, third) = (
        Server::sharing_through(surviving(), |_| {}).await,
        Server::sharing_through(surviving(), |_| {}).await,
    );

    let mut watchers = [
        second.subscriber("presence-room", Some(member(8))).await,
        third.subscriber("presence-room", Some(member(9))).await,
    ];
    // One member is only on the server that stops, and another is on a surviving server too...
    let _gone = [
        stopped.subscriber("presence-room", Some(member(1))).await,
        stopped.subscriber("presence-room", Some(member(2))).await,
        stopped.subscriber("presence-other", Some(member(1))).await,
    ];
    let _stays = second.subscriber("presence-room", Some(member(2))).await;
    second.publish(event("Ready", "presence-room")).await;
    for watcher in &mut watchers {
        watcher.until("Ready").await;
    }

    // The server stops without removing its members, as a server that crashes does...
    stopped.stop.send_replace(true);
    let reaped = async {
        loop {
            let reaped = second.metric("reverb_scaling_servers_reaped_total").await
                + third.metric("reverb_scaling_servers_reaped_total").await;
            if reaped > 0 {
                return reaped;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let reaped = tokio::time::timeout(Duration::from_secs(10), reaped)
        .await
        .expect("a surviving server cleans up within ten seconds");
    assert_eq!(reaped, 1);

    third.publish(event("Last", "presence-room")).await;
    for watcher in &mut watchers {
        assert_eq!(watcher.until("Last").await, [removed(1)]);
    }
    let subscribed = third.browser().await.subscribe("presence-room", Some(member(7))).await;
    assert_eq!(
        members(&subscribed),
        json!({ "count": 4, "ids": [2, 7, 8, 9], "hash": { "2": {}, "7": {}, "8": {}, "9": {} } })
    );
    // Nothing of the stopped server is left, and both survivors agree that only one of them cleaned up...
    stores(
        "EXISTS",
        &format!("{channel}:presence:users:3:app:presence-other"),
        &[],
        0,
    )
    .await;
    stores("ZCARD", &format!("{channel}:nodes"), &[], 2).await;
    assert_eq!(
        second.metric("reverb_scaling_servers_reaped_total").await
            + third.metric("reverb_scaling_servers_reaped_total").await,
        1
    );
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn an_event_redis_refuses_to_remember_still_reaches_every_server() {
    let (lines, _guard) = crate::reverb::tests::Lines::capture();
    let channel = channel();
    // Redis refuses a lifetime this long, as it refuses every `SET` once it's out of memory...
    let mut refused = scaling(&redis(), &channel);
    refused.timing.cache_ttl = Duration::MAX;
    let first = Server::sharing_through(refused, |_| {}).await;
    let second = Server::node(&redis(), &channel).await;
    let mut far = second.subscriber("cache-prices", None).await;
    assert_eq!(far.receive().await["event"], "pusher:cache_miss");
    far.subscribe("orders", None).await;

    // The event for the cache channel and the one published along with it both arrive...
    let batch = json!({ "batch": [event("Priced", "cache-prices"), event("Shipped", "orders")] });
    first.request("POST", "/apps/app/batch_events", Some(batch)).await;
    first.publish(event("Last", "orders")).await;
    let mut received = Vec::new();
    for _ in 0..3 {
        received.push(far.receive().await["event"].as_str().unwrap().to_owned());
    }
    received.sort();
    assert_eq!(received, ["Last", "Priced", "Shipped"]);

    first.metric_reaches("reverb_scaling_published_total", 3).await;
    assert_eq!(first.metric("reverb_scaling_publish_failures_total").await, 0);
    assert_eq!(
        stored::<i64>("EXISTS", &format!("{channel}:cache:3:app:cache-prices"), &[]).await,
        0
    );
    logged(
        &lines,
        "Reverb can't store the latest event of its cache channels in Redis, so new subscribers may miss it",
        1,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_cache_channels_latest_event_reaches_a_new_subscriber_on_any_server() {
    let channel = channel();
    let (first, second) = (
        Server::node(&redis(), &channel).await,
        Server::node(&redis(), &channel).await,
    );

    // Nobody is subscribed anywhere when the event is published...
    first.publish(event("Priced", "cache-prices")).await;
    let cached = format!("{channel}:cache:3:app:cache-prices");
    stores("EXISTS", &cached, &[], 1).await;
    let mut far = second.subscriber("cache-prices", None).await;
    let replayed = far.receive().await;
    assert_eq!(
        (&replayed["event"], &replayed["channel"]),
        (&json!("Priced"), &json!("cache-prices"))
    );
    let mut member = second.browser().await;
    let subscribed = member.subscribe("presence-cache-room", Some(self::member(1))).await;
    assert_eq!(members(&subscribed)["count"], 1);
    assert_eq!(member.receive().await["event"], "pusher:cache_miss");
    assert_eq!(
        first.subscriber("private-cache-orders", None).await.receive().await["event"],
        "pusher:cache_miss"
    );

    // A later event replaces it for every server, and the HTTP API reports the same event whichever server answers...
    second.publish(event("Repriced", "cache-prices")).await;
    assert_eq!(far.receive().await["event"], "Repriced");
    let mut near = first.subscriber("cache-prices", None).await;
    assert_eq!(near.receive().await["event"], "Repriced");
    for server in [&first, &second] {
        assert_eq!(
            server
                .get("/apps/app/channels/cache-prices", &[("info", "cache")])
                .await,
            (
                StatusCode::OK,
                json!({ "occupied": true, "cache": { "event": "Repriced", "data": "{}", "channel": "cache-prices" } })
            )
        );
        assert_eq!(
            server
                .get(
                    "/apps/app/channels",
                    &[("info", "cache"), ("filter_by_prefix", "cache-")]
                )
                .await
                .1,
            json!({ "channels": {
                "cache-prices": { "cache": { "event": "Repriced", "data": "{}", "channel": "cache-prices" } },
            } })
        );
    }
    // The servers' own messages aren't remembered...
    assert_eq!(
        stored::<i64>("EXISTS", &format!("{channel}:cache:3:app:presence-cache-room"), &[]).await,
        0
    );
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_cache_channels_event_is_forgotten_when_its_lifetime_ends() {
    let channel = channel();
    let mut forgetful = scaling(&redis(), &channel);
    forgetful.timing.cache_ttl = Duration::from_millis(200);
    let first = Server::sharing_through(forgetful, |_| {}).await;
    let second = Server::node(&redis(), &channel).await;
    let cached = format!("{channel}:cache:3:app:cache-prices");
    let mut near = first.subscriber("cache-prices", None).await;
    assert_eq!(near.receive().await["event"], "pusher:cache_miss");

    first.publish(event("Priced", "cache-prices")).await;
    assert_eq!(near.receive().await["event"], "Priced");
    let lifetime: i64 = stored("PTTL", &cached, &[]).await;
    assert!(lifetime <= 200, "{lifetime}");

    // The event's lifetime ends while the channel still has a subscriber...
    stores("EXISTS", &cached, &[], 0).await;
    let mut far = second.subscriber("cache-prices", None).await;
    assert_eq!(far.receive().await["event"], "pusher:cache_miss");
    assert_eq!(
        second
            .get("/apps/app/channels/cache-prices", &[("info", "cache")])
            .await
            .1,
        json!({ "occupied": true })
    );
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn the_connection_limit_counts_the_connections_of_every_server() {
    let channel = channel();
    let limited = |settings: &mut Settings| settings.max_connections = Some(2);
    let (first, second) = (
        Server::sharing_through(prompt(&redis(), &channel), limited).await,
        Server::sharing_through(prompt(&redis(), &channel), limited).await,
    );
    let elsewhere = "reverb_scaling_connections_elsewhere";

    let mut open = vec![first.browser().await, first.browser().await];
    second.metric_reaches(elsewhere, 2).await;
    let mut refused = second.connect("key").await;
    let error = refused.receive().await;
    assert_eq!(
        (&error["event"], &error["data"]["code"]),
        (&json!("pusher:error"), &json!(4004))
    );

    // A connection that closes on one server makes room on the other...
    open.pop().unwrap().socket.close(None).await.unwrap();
    second.metric_reaches(elsewhere, 1).await;
    open.push(second.browser().await);
    first.metric_reaches(elsewhere, 1).await;
    let error = first.connect("key").await.receive().await;
    assert_eq!(error["data"]["code"], 4004);
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_server_that_loses_redis_keeps_its_own_state_and_shares_it_again_afterwards() {
    let (lines, _guard) = crate::reverb::tests::Lines::capture();
    let channel = channel();
    let proxy = Proxy::start().await;
    let mut through_proxy = connecting(ConnectionConfig::new(&proxy.url), &channel, Duration::from_secs(2));
    through_proxy.timing.heartbeat = Duration::from_millis(50);
    let cut_off = Server::sharing_through(through_proxy, |_| {}).await;
    let other = Server::sharing_through(prompt(&redis(), &channel), |_| {}).await;
    let mut near = cut_off.subscriber("presence-room", Some(member(1))).await;
    let mut far = other.subscriber("presence-room", Some(member(2))).await;
    let mut cached = cut_off.subscriber("cache-prices", None).await;
    assert_eq!(cached.receive().await["event"], "pusher:cache_miss");
    other.publish(event("Ready", "presence-room")).await;
    assert_eq!(near.until("Ready").await, [added(member(2))]);
    // The other server may hear that the first member joined only once its own subscriber waits for the
    // channel's members, who then hears of a member that its list already has...
    let heard = far.until("Ready").await;
    assert!(heard.is_empty() || heard == [added(member(1))], "{heard:?}");
    cut_off.metric_reaches("reverb_scaling_connections_elsewhere", 1).await;

    proxy.drop_connections(true);
    cut_off.sharing(false).await;
    cut_off.subscribed(false).await;
    // The server lists its own members, tells its own connections who joins, and counts its own connections...
    let mut joined = cut_off.browser().await;
    let subscribed = joined.subscribe("presence-room", Some(member(3))).await;
    assert_eq!(
        members(&subscribed),
        json!({ "count": 2, "ids": [1, 3], "hash": { "1": {}, "3": {} } })
    );
    assert_eq!(near.receive().await, {
        let (event, data) = added(member(3));
        json!({ "event": event, "channel": "presence-room", "data": data })
    });
    cut_off.metric_reaches("reverb_scaling_connections_elsewhere", 0).await;
    // and remembers a cache channel's event itself...
    cut_off.publish(event("Priced", "cache-prices")).await;
    assert_eq!(cached.receive().await["event"], "Priced");
    let mut late = cut_off.subscriber("cache-prices", None).await;
    assert_eq!(late.receive().await["event"], "Priced");

    proxy.drop_connections(false);
    cut_off.sharing(true).await;
    // The member who joined during the outage joins the cluster once, and the member the cluster knew doesn't again...
    let users = format!("{channel}:presence:users:3:app:presence-room");
    stores("HGET", &users, &["3"], Some("1:3".to_owned())).await;
    stores("HGET", &users, &["1"], Some("1:1".to_owned())).await;
    other.publish(event("Restored", "presence-room")).await;
    assert_eq!(far.until("Restored").await, [added(member(3))]);
    // The server's own connections heard of the member when they joined, and hear of them again...
    assert_eq!(near.until("Restored").await, [added(member(3))]);
    let subscribed = other.browser().await.subscribe("presence-room", Some(member(2))).await;
    assert_eq!(
        members(&subscribed),
        json!({ "count": 3, "ids": [1, 2, 3], "hash": { "1": {}, "2": {}, "3": {} } })
    );
    joined.socket.close(None).await.unwrap();
    stores("HGET", &users, &["3"], None::<String>).await;
    other.publish(event("Last", "presence-room")).await;
    assert_eq!(far.until("Last").await, [removed(3)]);
    assert_eq!(near.until("Last").await, [removed(3)]);

    cut_off.metric_reaches("reverb_scaling_state_fallbacks_total", 1).await;
    assert_eq!(other.metric("reverb_scaling_state_fallbacks_total").await, 0);
    logged(
        &lines,
        "Reverb can't share its presence members, cache channels, and connection count, so it keeps its own",
        1,
    )
    .await;
    // Each server says so when it starts to share, and the server that lost Redis when it shares again...
    logged(
        &lines,
        "Reverb is sharing its presence members, cache channels, and connection count with the cluster",
        3,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_server_that_was_presumed_stopped_adds_its_members_again() {
    let channel = channel();
    // The server's next heartbeat is three seconds away, long after the other server has cleaned up...
    let mut slow = scaling(&redis(), &channel);
    slow.timing.heartbeat = Duration::from_secs(3);
    let presumed = Server::sharing_through(slow, |_| {}).await;
    let mut cleaning = prompt(&redis(), &channel);
    cleaning.timing.grace = Duration::ZERO;
    let other = Server::sharing_through(cleaning, |_| {}).await;
    let mut watcher = other.subscriber("presence-room", Some(member(9))).await;
    let near = presumed.subscriber("presence-room", Some(member(1))).await;
    other.publish(event("Ready", "presence-room")).await;
    assert_eq!(watcher.until("Ready").await, [added(member(1))]);

    // Its deadline passes while it still runs, as when a server stalls or can't reach Redis for a while...
    let node = near.id.split_once('.').unwrap().0;
    let _: i64 = stored("ZADD", &format!("{channel}:nodes"), &["0", node]).await;
    let left = watcher.receive().await;
    assert_eq!(
        (left["event"].as_str().unwrap().to_owned(), left["data"].clone()),
        removed(1)
    );
    other.metric_reaches("reverb_scaling_servers_reaped_total", 1).await;

    // With its next heartbeat the server finds out, and its members join again...
    let back = watcher.receive().await;
    assert_eq!(
        (back["event"].as_str().unwrap().to_owned(), back["data"].clone()),
        added(member(1))
    );
    stores(
        "HGET",
        &format!("{channel}:presence:users:3:app:presence-room"),
        &["1"],
        Some("1:1".to_owned()),
    )
    .await;
    stores("ZCARD", &format!("{channel}:nodes"), &[], 2).await;
}

#[tokio::test]
#[ignore = "requires LARAVEL_TEST_REDIS_URL pointing to a disposable Redis server"]
async fn a_cluster_lists_as_many_members_as_the_application_says_and_relays_public_client_events() {
    let channel = channel();
    let configure = |limit: usize| {
        move |app: &mut Settings| {
            app.max_listed_members = Some(limit);
            app.public_client_events = true;
        }
    };
    let (first, second) = (
        Server::sharing_through(prompt(&redis(), &channel), configure(2)).await,
        Server::sharing_through(prompt(&redis(), &channel), configure(0)).await,
    );

    // Every member on every server is counted, and as many are listed as the server's application says...
    let mut browsers = Vec::new();
    for user in 1..=3 {
        let mut browser = first.browser().await;
        let subscribed = browser.subscribe("presence-room", Some(member(user))).await;
        let presence = &subscribed["data"]["presence"];
        let listed = usize::try_from(user.min(2)).unwrap();
        assert_eq!(presence["count"], user);
        assert_eq!(presence["ids"].as_array().unwrap().len(), listed);
        assert_eq!(presence["hash"].as_object().unwrap().len(), listed);
        browsers.push(browser);
    }
    let mut unlisted = second.browser().await;
    let subscribed = unlisted.subscribe("presence-room", Some(member(4))).await;
    assert_eq!(
        subscribed["data"]["presence"],
        json!({ "count": 4, "ids": [], "hash": {} })
    );
    let (status, users) = second
        .request("GET", "/apps/app/channels/presence-room/users", None)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(users["users"].as_array().unwrap().len(), 4);

    // A client event on a public channel reaches the subscribers on the other server...
    let mut near = first.subscriber("orders", None).await;
    let mut far = second.subscriber("orders", None).await;
    let typing = json!({ "event": "client-typing", "channel": "orders", "data": { "draft": true } });
    near.send(typing.clone()).await;
    assert_eq!(far.receive().await, typing);
}
