//! A channel and its subscribers.

use std::borrow::Borrow;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use indexmap::IndexMap;
use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Map, Value};

use super::connection::{OUTBOX_CAPACITY, Outbox};
use super::frame::{self, Frame};
use super::state::Member;

/// One server's socket IDs, which no other server of its cluster hands out.
///
/// Each server starts with a random 64-bit number of its own, and every ID it hands out begins
/// with that number. A server that starts beside a thousand others picks one of their numbers
/// with a probability of about `2^-54`, so the IDs stay unique across a cluster without the
/// servers agreeing on them, which they couldn't while Redis is unavailable. A server that
/// restarts takes a new number, so it doesn't repeat an ID it handed out before.
///
/// The rest of an ID is random too. A socket ID keeps an event from its sender, so a browser that
/// could work out another connection's ID could make that connection miss an event.
#[derive(Debug)]
pub(super) struct Node {
    id: u64,
}

impl Node {
    pub(super) fn new() -> Self {
        Self {
            id: getrandom::u64().expect("the operating system provides random numbers"),
        }
    }

    /// The server's number, which also marks the messages it publishes for its cluster.
    pub(super) fn id(&self) -> u64 {
        self.id
    }

    /// A new ID, in the `digits.digits` form that Pusher clients send back in `X-Socket-ID`: the
    /// server's number, then a random 64-bit number, which nobody can guess from the IDs they
    /// know. Two of a server's connections would share one with a probability of about `2^-64`.
    pub(super) fn socket_id(&self) -> SocketId {
        let random = getrandom::u64().expect("the operating system provides random numbers");

        SocketId(format!("{}.{random}", self.id).into())
    }
}

/// A connection's socket ID, such as `11400714819323198485.42`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct SocketId(Arc<str>);

impl SocketId {
    pub(super) fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&str> for SocketId {
    fn from(id: &str) -> Self {
        Self(id.into())
    }
}

impl Borrow<str> for SocketId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SocketId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Who may subscribe to a channel, decided by its name's prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    /// Anyone.
    Public,
    /// Connections the application authorized, for a channel whose name starts with `private`.
    Private,
    /// Connections the application authorized as a member, for a channel whose name starts with
    /// `presence`. Subscribers learn who else is subscribed.
    Presence,
}

impl Kind {
    pub(super) const ALL: [Self; 3] = [Self::Public, Self::Private, Self::Presence];

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Public => "public",
            Self::Private => "private",
            Self::Presence => "presence",
        }
    }
}

/// How many of a channel's messages the server holds back for a subscriber that waits for its
/// subscription's answer. The answer and a cache channel's event go to the connection ahead of
/// them, and all of it has to fit what may wait for a connection.
const HELD_CAPACITY: usize = OUTBOX_CAPACITY - 2;

/// Whether a channel replays its latest event to new subscribers.
#[derive(Debug)]
enum Cache {
    /// The channel doesn't replay events.
    Off,
    /// The channel replays events, but hasn't had one yet.
    Empty,
    /// The latest event, which new subscribers receive.
    Event(Frame),
}

/// A connection's subscription to a channel.
#[derive(Debug)]
pub(super) struct Subscriber {
    outbox: Outbox,
    /// The subscription's `channel_data`: for a presence channel, the member's `user_id` and
    /// `user_info`.
    pub(super) data: Map<String, Value>,
    /// The `user_id` in `data`, as [`user_key`] compares it.
    user: Option<String>,
    /// What the subscriber waits for, while the server asks its cluster about the channel.
    waiting: Option<Waiting>,
    /// Whether the cluster's member list has the subscriber's connection, since the cluster
    /// answered its subscription. The cluster has never heard of the others, unless the server
    /// has sent it the channel's members since.
    registered: bool,
}

/// A subscription whose answer waits for what the cluster knows of the channel.
#[derive(Debug)]
pub(super) struct Waiting {
    /// The number that tells this wait from the connection's earlier ones.
    ticket: u64,
    /// Whether the subscriber joined this server's channel as a new member.
    pub(super) joins: bool,
    /// The channel's messages since, which follow the subscription's answer.
    pub(super) frames: Vec<Frame>,
}

impl Subscriber {
    pub(super) fn new(outbox: Outbox, data: Map<String, Value>) -> Self {
        let mut subscriber = Self {
            outbox,
            data,
            user: None,
            waiting: None,
            registered: false,
        };
        subscriber.user = subscriber.user_id().map(user_key);

        subscriber
    }

    /// The subscriber as a presence channel's member list keeps them. `None` without a user ID.
    pub(super) fn member(&self) -> Option<Member> {
        Some(Member {
            user: self.user.clone()?,
            id: frame::json(self.user_id()?),
            data: frame::json(&self.data),
        })
    }

    /// Queues `frame` for the subscriber, behind its subscription's answer. A subscriber that
    /// waits for the answer while more messages arrive than a connection may have waiting isn't
    /// let in any more than a connection that doesn't read is.
    fn send(&mut self, frame: Frame) {
        match &mut self.waiting {
            None => self.outbox.send(frame),
            Some(waiting) if waiting.frames.len() < HELD_CAPACITY => waiting.frames.push(frame),
            Some(_) => self.outbox.overflow(),
        }
    }

    pub(super) fn user_id(&self) -> Option<&Value> {
        self.data
            .get("user_id")
            .filter(|id| !matches!(id, Value::Null | Value::Array(_) | Value::Object(_)))
    }
}

/// Compares user IDs by their text, so the number `1` and the string `"1"` name the same user.
pub(super) fn user_key(id: &Value) -> String {
    match id {
        Value::String(id) => id.clone(),
        id => id.to_string(),
    }
}

#[derive(Debug)]
pub(super) struct Channel {
    pub(super) kind: Kind,
    cache: Cache,
    subscribers: IndexMap<SocketId, Subscriber>,
    /// A presence channel's members by user ID, in the order they joined, each with its
    /// connections in the order they subscribed. A member's first connection stands for them.
    members: IndexMap<String, Vec<SocketId>>,
    /// How many of a presence channel's subscribers have no user ID.
    anonymous: usize,
}

impl Channel {
    pub(super) fn new(name: &str) -> Self {
        Self {
            kind: Self::kind_of(name),
            cache: if Self::is_cache(name) { Cache::Empty } else { Cache::Off },
            subscribers: IndexMap::new(),
            members: IndexMap::new(),
            anonymous: 0,
        }
    }

    pub(super) fn kind_of(name: &str) -> Kind {
        if name.starts_with("private") {
            Kind::Private
        } else if name.starts_with("presence") {
            Kind::Presence
        } else {
            Kind::Public
        }
    }

    /// Whether the channel called `name` replays its latest event to new subscribers.
    pub(super) fn is_cache(name: &str) -> bool {
        name.starts_with("private-cache-") || name.starts_with("presence-cache-") || name.starts_with("cache")
    }

    pub(super) fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
    }

    /// Adds `socket`'s subscription, replacing one it already has. Returns whether the
    /// subscriber joins a presence channel as a new member, which the other members are told.
    pub(super) fn subscribe(&mut self, socket: SocketId, subscriber: Subscriber) -> bool {
        self.unsubscribe(&socket);
        let joins = self.kind == Kind::Presence
            && match &subscriber.user {
                Some(user) => {
                    let sockets = self.members.entry(user.clone()).or_default();
                    sockets.push(socket.clone());
                    sockets.len() == 1
                }
                None => {
                    self.anonymous += 1;
                    true
                }
            };
        self.subscribers.insert(socket, subscriber);

        joins
    }

    /// Adds `socket`'s subscription as [`subscribe`](Self::subscribe) does, and holds the
    /// channel's messages back for it until it's [released](Self::release) under `ticket`.
    pub(super) fn hold(&mut self, socket: &SocketId, mut subscriber: Subscriber, ticket: u64) {
        subscriber.waiting = Some(Waiting {
            ticket,
            joins: false,
            frames: Vec::new(),
        });
        let joins = self.subscribe(socket.clone(), subscriber);
        if let Some(waiting) = self.subscribers.get_mut(socket).and_then(|held| held.waiting.as_mut()) {
            waiting.joins = joins;
        }
    }

    /// Stops holding messages back for `socket`'s subscription, and returns where its messages
    /// go and what it waited with. `None` unless the subscription still waits under `ticket`.
    /// `registered` says whether the cluster's member list has the subscriber's connection.
    pub(super) fn release(&mut self, socket: &SocketId, ticket: u64, registered: bool) -> Option<(Outbox, Waiting)> {
        let subscriber = self.subscribers.get_mut(socket)?;
        let waiting = subscriber.waiting.take_if(|waiting| waiting.ticket == ticket)?;
        subscriber.registered = registered;

        Some((subscriber.outbox.clone(), waiting))
    }

    /// Whether the cluster's member list had `socket`'s connection when it answered the
    /// connection's subscription.
    pub(super) fn is_registered(&self, socket: &SocketId) -> bool {
        self.subscribers.get(socket).is_some_and(|held| held.registered)
    }

    /// Whether `socket` is subscribed as a presence member.
    pub(super) fn has_member(&self, socket: &SocketId) -> bool {
        self.kind == Kind::Presence && self.subscribers.get(socket).is_some_and(|held| held.user.is_some())
    }

    /// Each connection that's subscribed as a presence member.
    #[cfg_attr(
        not(feature = "redis"),
        expect(dead_code, reason = "only a Redis connection keeps the cluster's member list")
    )]
    pub(super) fn connections(&self) -> Vec<(SocketId, Member)> {
        self.subscribers
            .iter()
            .filter_map(|(socket, subscriber)| Some((socket.clone(), subscriber.member()?)))
            .collect()
    }

    /// The `channel_data` of `socket`'s subscription, as JSON.
    pub(super) fn data_of(&self, socket: &SocketId) -> Option<String> {
        Some(frame::json(&self.subscribers.get(socket)?.data))
    }

    /// Removes `socket`'s subscription. Returns the subscriber's user ID when it was a presence
    /// member's last connection, so the member has left.
    pub(super) fn unsubscribe(&mut self, socket: &SocketId) -> Option<Option<Value>> {
        let subscriber = self.subscribers.swap_remove(socket)?;
        if self.kind != Kind::Presence {
            return Some(None);
        }
        let Some(user) = &subscriber.user else {
            self.anonymous -= 1;
            return Some(None);
        };

        let sockets = self.members.get_mut(user).expect("a member's connections are listed");
        sockets.retain(|other| other != socket);
        if !sockets.is_empty() {
            return Some(None);
        }
        self.members.shift_remove(user);

        Some(subscriber.user_id().cloned())
    }

    /// Queues `frame` for each subscriber other than `except`, and returns how many it reached.
    pub(super) fn broadcast(&mut self, frame: &Frame, except: Option<&str>) -> usize {
        let skipped = except.and_then(|socket| self.subscribers.get_index_of(socket));
        for (index, subscriber) in self.subscribers.values_mut().enumerate() {
            if Some(index) != skipped {
                subscriber.send(frame.clone());
            }
        }

        self.subscribers.len() - usize::from(skipped.is_some())
    }

    /// Sends each subscriber of the presence channel `name` the member list `roster` again, as
    /// the answer to a subscription carries it, or the list this server keeps without one.
    /// Pusher clients replace their member list with it. A subscriber that still waits for its
    /// subscription's answer receives the list with that. Returns how many subscribers it sent
    /// the list.
    #[cfg(feature = "redis")]
    pub(super) fn refresh(&self, name: &str, roster: Option<&str>, listed: Option<usize>) -> usize {
        if self.kind != Kind::Presence {
            return 0;
        }
        let members = match roster {
            Some(roster) => frame::subscription_succeeded(name, roster),
            None => frame::subscription_succeeded(name, &self.subscription_data(listed)),
        };
        let mut sent = 0;
        for subscriber in self.subscribers.values().filter(|held| held.waiting.is_none()) {
            subscriber.outbox.send(members.clone());
            sent += 1;
        }

        sent
    }

    /// Each member, by their first connection's subscription.
    fn members(&self) -> impl Iterator<Item = (&str, &Subscriber)> {
        self.members
            .iter()
            .map(|(user, sockets)| (user.as_str(), &self.subscribers[&sockets[0]]))
    }

    pub(super) fn user_count(&self) -> usize {
        self.members.len()
    }

    pub(super) fn user_ids(&self) -> Vec<Value> {
        self.members()
            .filter_map(|(_, member)| member.user_id().cloned())
            .collect()
    }

    /// The `data` of `pusher_internal:subscription_succeeded`, as JSON: the members of a
    /// presence channel, or an empty object for other channels. A channel with more than `listed`
    /// members lists that many of them, and counts them all.
    pub(super) fn subscription_data(&self, listed: Option<usize>) -> String {
        if self.kind != Kind::Presence {
            return "{}".to_owned();
        }

        frame::json(&Roster::of(self, listed.unwrap_or(usize::MAX)))
    }

    /// Remembers `frame` for later subscribers, if this is a cache channel.
    pub(super) fn remember(&mut self, frame: &Frame) {
        if !matches!(self.cache, Cache::Off) {
            self.cache = Cache::Event(frame.clone());
        }
    }

    /// Remembers a client event as [`remember`](Self::remember) does, unless anyone may subscribe
    /// to the channel, and so choose what its later subscribers receive first.
    pub(super) fn remember_client_event(&mut self, frame: &Frame) {
        if self.kind != Kind::Public {
            self.remember(frame);
        }
    }

    /// What a cache channel sends a new subscriber: its latest event, or a `pusher:cache_miss`.
    /// `None` for other channels.
    pub(super) fn replay(&self, name: &str) -> Option<Frame> {
        match &self.cache {
            Cache::Off => None,
            Cache::Empty => Some(frame::cache_miss(name)),
            Cache::Event(frame) => Some(frame.clone()),
        }
    }

    /// What this server knows of the channel, for the cluster to [merge](Details::merge): its
    /// subscribers, with its members' user IDs when `info` asks for `user_count`, and its latest
    /// event when `info` asks for `cache`.
    pub(super) fn details(&self, info: &Info) -> Details {
        Details {
            subscriptions: self.subscribers.len(),
            users: if info.wants("user_count") {
                self.user_ids()
            } else {
                Vec::new()
            },
            cache: match &self.cache {
                Cache::Event(frame) if info.wants("cache") => serde_json::from_str(frame.as_str()).ok(),
                _ => None,
            },
        }
    }

    /// The channel's details that `info` asks for, from `occupied`, `user_count`,
    /// `subscription_count`, and `cache`.
    pub(super) fn info(&self, info: &Info) -> Map<String, Value> {
        let mut details = Map::new();
        if info.wants("occupied") {
            details.insert("occupied".into(), (!self.subscribers.is_empty()).into());
        }
        if info.wants("user_count") && self.kind == Kind::Presence {
            details.insert("user_count".into(), self.user_count().into());
        }
        if info.wants("subscription_count") && self.kind != Kind::Presence {
            details.insert("subscription_count".into(), self.subscribers.len().into());
        }
        if info.wants("cache")
            && let Cache::Event(frame) = &self.cache
            && let Ok(event) = serde_json::from_str::<Value>(frame.as_str())
        {
            details.insert("cache".into(), event);
        }

        details
    }
}

/// A presence channel's member list, as `{"presence":{"count":…,"ids":[…],"hash":{…}}}`.
#[derive(Serialize)]
struct Roster<'a> {
    presence: Members<'a>,
}

#[derive(Serialize)]
struct Members<'a> {
    count: usize,
    ids: Vec<&'a Value>,
    hash: IndexMap<&'a str, UserInfo<'a>>,
}

/// A member's `user_info`, or an empty object when they have none.
struct UserInfo<'a>(Option<&'a Value>);

impl Serialize for UserInfo<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap as _;

        match self.0 {
            Some(info) => info.serialize(serializer),
            None => serializer.serialize_map(Some(0))?.end(),
        }
    }
}

impl<'a> Roster<'a> {
    fn of(channel: &'a Channel, listed: usize) -> Self {
        // A subscriber without a user ID makes the member list unknowable, so it's empty...
        let count = if channel.anonymous > 0 {
            0
        } else {
            channel.members.len()
        };
        let members = || channel.members().take(count.min(listed));

        Self {
            presence: Members {
                count,
                ids: members().filter_map(|(_, member)| member.user_id()).collect(),
                hash: members()
                    .map(|(user, member)| {
                        (
                            user,
                            UserInfo(member.data.get("user_info").filter(|info| !info.is_null())),
                        )
                    })
                    .collect(),
            },
        }
    }
}

/// What one server of a cluster knows of a channel. The servers' details [merge](Self::merge)
/// into the channel's details across the cluster.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(super) struct Details {
    /// How many connections are subscribed.
    #[serde(default)]
    subscriptions: usize,
    /// The user IDs of a presence channel's members.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    users: Vec<Value>,
    /// A cache channel's latest event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cache: Option<Value>,
}

impl Details {
    /// Adds what another server knows of the channel. A user who is a member on both servers is
    /// one member. The cached event is the first server's that has one, which only stands while
    /// the servers can't read the event the cluster [shares](super::state).
    #[cfg_attr(
        not(any(feature = "redis", test)),
        expect(dead_code, reason = "only a server with a Redis connection hears the others")
    )]
    pub(super) fn merge(&mut self, other: Self) {
        self.subscriptions = self.subscriptions.saturating_add(other.subscriptions);
        if !other.users.is_empty() {
            let mut known: HashSet<String> = self.users.iter().map(user_key).collect();
            self.users
                .extend(other.users.into_iter().filter(|user| known.insert(user_key(user))));
        }
        if self.cache.is_none() {
            self.cache = other.cache;
        }
    }

    pub(super) fn user_ids(&self) -> &[Value] {
        &self.users
    }

    /// Sets the cached event to the one the cluster shares.
    #[cfg(feature = "redis")]
    pub(super) fn remember(&mut self, event: Option<Value>) {
        self.cache = event;
    }

    /// The details of the channel `name` that `info` asks for, as [`Channel::info`] reports them
    /// for one server.
    pub(super) fn info(&self, name: &str, info: &Info) -> Map<String, Value> {
        let presence = Channel::kind_of(name) == Kind::Presence;
        let mut details = Map::new();
        if info.wants("occupied") {
            details.insert("occupied".into(), (self.subscriptions > 0).into());
        }
        if info.wants("user_count") && presence {
            details.insert("user_count".into(), self.users.len().into());
        }
        if info.wants("subscription_count") && !presence {
            details.insert("subscription_count".into(), self.subscriptions.into());
        }
        if info.wants("cache")
            && let Some(event) = &self.cache
        {
            details.insert("cache".into(), event.clone());
        }

        details
    }
}

/// The comma-separated attributes an HTTP API request asks about channels, such as
/// `user_count,subscription_count`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct Info(Vec<String>);

impl Info {
    pub(super) fn parse(info: &str) -> Self {
        Self(info.split(',').map(|attribute| attribute.trim().to_owned()).collect())
    }

    pub(super) fn with(mut self, attribute: &str) -> Self {
        self.0.push(attribute.to_owned());

        self
    }

    /// Every attribute that any of `asked` asks for.
    pub(super) fn all(asked: &[Self]) -> Self {
        Self(asked.iter().flat_map(|info| info.0.iter().cloned()).collect())
    }

    pub(super) fn wants(&self, attribute: &str) -> bool {
        self.0.iter().any(|wanted| wanted == attribute)
    }
}

/// The details of a channel that has no subscribers, and so doesn't exist.
pub(super) fn vacant_info(info: &Info) -> Map<String, Value> {
    let mut details = Map::new();
    if info.wants("occupied") {
        details.insert("occupied".into(), false.into());
    }

    details
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn socket_ids_cant_be_guessed_from_the_ones_before_them() {
        let node = Node::new();
        let ids: Vec<SocketId> = (0..256).map(|_| node.socket_id()).collect();
        let parts = |id: &SocketId| {
            let (server, connection) = id.as_str().split_once('.').unwrap();

            (server.parse::<u64>().unwrap(), connection.parse::<u64>().unwrap())
        };

        // Pusher clients send an ID back as `digits.digits`, and each of a server's IDs starts with its number...
        assert!(ids.iter().all(|id| parts(id).0 == node.id()));
        assert_eq!(ids.iter().collect::<HashSet<_>>().len(), ids.len());
        // No ID follows from the one before it, as a counter's would...
        let steps: HashSet<u64> = ids
            .windows(2)
            .map(|pair| parts(&pair[1]).1.wrapping_sub(parts(&pair[0]).1))
            .collect();
        assert_eq!(steps.len(), ids.len() - 1);
        assert!(ids.iter().any(|id| parts(id).1 > u64::from(u32::MAX)));
    }

    fn subscribe(channel: &mut Channel, socket: &str, data: Value) -> bool {
        let Value::Object(data) = data else {
            panic!("expected an object");
        };

        channel.subscribe(SocketId(socket.into()), Subscriber::new(Outbox::new().0, data))
    }

    fn subscription_data(channel: &Channel) -> Value {
        serde_json::from_str(&channel.subscription_data(None)).expect("the member list is JSON")
    }

    #[test]
    fn names_choose_the_kind_and_cache() {
        let cases = [
            ("orders", Kind::Public, false),
            ("private-orders.1", Kind::Private, false),
            ("presence-team.1", Kind::Presence, false),
            ("cache-prices", Kind::Public, true),
            ("private-cache-prices", Kind::Private, true),
            ("presence-cache-room", Kind::Presence, true),
        ];

        for (name, kind, cached) in cases {
            let channel = Channel::new(name);
            assert_eq!(channel.kind, kind, "{name}");
            assert_eq!(channel.replay(name).is_some(), cached, "{name}");
        }
    }

    #[test]
    fn presence_lists_each_user_once_by_their_first_subscription() {
        let mut channel = Channel::new("presence-team.1");
        assert!(subscribe(
            &mut channel,
            "1.1",
            json!({ "user_id": 7, "user_info": { "name": "Taylor" } }),
        ));
        assert!(subscribe(&mut channel, "2.2", json!({ "user_id": "9" })));
        assert!(!subscribe(
            &mut channel,
            "3.3",
            json!({ "user_id": "7", "user_info": { "name": "Other tab" } }),
        ));

        assert_eq!(
            subscription_data(&channel),
            json!({ "presence": {
                "count": 2,
                "ids": [7, "9"],
                "hash": { "7": { "name": "Taylor" }, "9": {} },
            } })
        );
        assert_eq!(channel.info(&Info::parse("user_count,subscription_count")), {
            let mut details = Map::new();
            details.insert("user_count".into(), 2.into());
            details
        });
    }

    #[test]
    fn a_member_leaves_with_their_last_connection_and_their_next_one_stands_for_them() {
        let mut channel = Channel::new("presence-team.1");
        subscribe(&mut channel, "1.1", json!({ "user_id": 7, "user_info": { "tab": 1 } }));
        subscribe(&mut channel, "2.2", json!({ "user_id": 9 }));
        subscribe(
            &mut channel,
            "3.3",
            json!({ "user_id": "7", "user_info": { "tab": 2 } }),
        );

        assert_eq!(channel.unsubscribe(&SocketId("1.1".into())), Some(None));
        assert_eq!(
            subscription_data(&channel),
            json!({ "presence": { "count": 2, "ids": ["7", 9], "hash": { "7": { "tab": 2 }, "9": {} } } })
        );
        assert_eq!(channel.unsubscribe(&SocketId("3.3".into())), Some(Some(json!("7"))));
        assert_eq!(channel.unsubscribe(&SocketId("3.3".into())), None);
        assert_eq!(channel.user_ids(), [json!(9)]);
    }

    #[test]
    fn a_subscriber_without_a_user_id_empties_the_member_list() {
        let mut channel = Channel::new("presence-team.1");
        subscribe(&mut channel, "1.1", json!({ "user_id": 7 }));
        subscribe(&mut channel, "2.2", json!({}));

        assert_eq!(
            subscription_data(&channel),
            json!({ "presence": { "count": 0, "ids": [], "hash": {} } })
        );

        channel.unsubscribe(&SocketId("2.2".into()));
        assert_eq!(
            subscription_data(&channel),
            json!({ "presence": { "count": 1, "ids": [7], "hash": { "7": {} } } })
        );
    }
}
