//! What the Reverb servers of a cluster keep together in Redis: the members of presence channels,
//! the latest event of cache channels, and how many connections each server holds.
//!
//! A server that [scales](super::scaling) keeps one member list for each presence channel in
//! Redis. A Lua script changes the list and publishes `member_added` or `member_removed` on the
//! scaling channel as one step, so a user who is connected to several servers joins once, with
//! their first connection anywhere, and leaves once, with their last. The servers hear of the
//! changes in the order Redis made them.
//!
//! A new subscriber of a presence or cache channel waits for what Redis knows of the channel.
//! Meanwhile the server holds back the channel's messages for it, and sends them after the
//! subscription's answer. The subscriber misses nothing, and may hear again of a change that its
//! member list already shows.
//!
//! The list records each member's connections by socket ID, and every change names a socket, so
//! repeating a change does nothing. A server can therefore [send its channels again](Op::Sync)
//! whenever it may have missed a change: after an outage, after its queue was full, and every few
//! minutes regardless.
//!
//! Each server also keeps a deadline in Redis that it pushes back every few seconds. A server
//! whose deadline has passed has stopped, and the others remove its connections from the member
//! lists. A script removes each connection and publishes the `member_removed` it causes as one
//! step, so however many servers clean up, each member leaves once.
//!
//! A server that stops removes its own connections, deadline, and connection counts the same way,
//! so the others don't wait for its deadline to pass. It does so once its connections have closed
//! and their browsers have had a moment to connect to another server, rather than as each
//! connection closes, so a member who connects again in time never leaves. The heartbeat also reads the latest request
//! to restart, for a server that wasn't subscribed when the request was published.
//!
//! While a server can't reach Redis, or isn't subscribed to the scaling channel, it keeps its own
//! member lists, cached events, and connection count, as a server that doesn't scale does.

use std::hash::{Hash as _, Hasher as _};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use tokio::sync::mpsc;

use super::channel::SocketId;

/// How many changes may wait for each of the tasks that make them in Redis. A server that's
/// further behind lets new subscribers in with what it knows itself, and sends its channels again
/// later.
const QUEUE_CAPACITY: usize = 4096;

/// At most how many tasks make the server's changes in Redis.
const MAX_WORKERS: usize = 8;

/// A presence member, as the member list keeps them.
#[derive(Debug)]
#[cfg_attr(
    not(feature = "redis"),
    expect(dead_code, reason = "only a Redis connection keeps the member list")
)]
pub(super) struct Member {
    /// The user ID as [`user_key`](super::channel::user_key) compares it.
    pub(super) user: String,
    /// The user ID as JSON, which `member_removed` carries.
    pub(super) id: String,
    /// The subscription's `channel_data` as JSON, which `member_added` carries.
    pub(super) data: String,
}

/// A change to what the cluster knows of the channel `channel` of the application `app`.
#[derive(Debug)]
#[cfg_attr(
    not(feature = "redis"),
    expect(dead_code, reason = "only a Redis connection makes the changes")
)]
pub(super) enum Op {
    /// The connection `socket` subscribed, as `member` when it's a presence member, and waits for
    /// the channel's member list and cached event under `ticket`.
    Join {
        app: String,
        channel: String,
        socket: SocketId,
        ticket: u64,
        member: Option<Member>,
    },
    /// The presence member's connection `socket` unsubscribed or closed.
    Leave {
        app: String,
        channel: String,
        socket: SocketId,
    },
    /// The member list has to match this server's members again.
    Sync { app: String, channel: String },
}

impl Op {
    fn place(&self) -> (&str, &str) {
        match self {
            Self::Join { app, channel, .. } | Self::Leave { app, channel, .. } | Self::Sync { app, channel } => {
                (app, channel)
            }
        }
    }
}

/// What the cluster knows of a channel, for a subscriber that waited for it.
#[derive(Debug)]
pub(super) struct Welcome {
    /// A presence channel's member list, as the `data` of `subscription_succeeded`.
    pub(super) roster: Option<String>,
    /// A cache channel's latest event.
    pub(super) cached: Option<String>,
}

/// The server's side of what the cluster shares: whether it's sharing, and the changes that wait
/// to be made in Redis.
#[derive(Debug)]
pub(super) struct State {
    /// Whether the server reads and writes the cluster's state, rather than keep its own.
    sharing: AtomicBool,
    /// Whether Redis may have missed a change, so the server has to send its channels again.
    stale: AtomicBool,
    /// Whether the server has written its deadline to Redis, so it has a place in the cluster to
    /// give up when it stops.
    #[cfg(feature = "redis")]
    registered: AtomicBool,
    /// Whether the server is stopping, so it leaves its members in Redis until it leaves the
    /// cluster. A member who connects to another server meanwhile then never leaves.
    leaving: AtomicBool,
    tickets: AtomicU64,
    /// Each channel's changes go to one task, which keeps their order.
    queues: Vec<mpsc::Sender<Op>>,
    #[cfg(feature = "redis")]
    store: std::sync::OnceLock<Arc<redis::Store>>,
}

impl State {
    /// A server's state, with a task's worth of changes to make for every other CPU.
    pub(super) fn new() -> (Arc<Self>, Vec<mpsc::Receiver<Op>>) {
        let cpus = std::thread::available_parallelism().map_or(4, usize::from);
        let (queues, waiting) = (0..(cpus / 2).clamp(1, MAX_WORKERS))
            .map(|_| mpsc::channel(QUEUE_CAPACITY))
            .unzip();
        let state = Self {
            sharing: AtomicBool::new(false),
            stale: AtomicBool::new(false),
            #[cfg(feature = "redis")]
            registered: AtomicBool::new(false),
            leaving: AtomicBool::new(false),
            tickets: AtomicU64::new(1),
            queues,
            #[cfg(feature = "redis")]
            store: std::sync::OnceLock::new(),
        };

        (Arc::new(state), waiting)
    }

    pub(super) fn is_sharing(&self) -> bool {
        self.sharing.load(Ordering::Relaxed)
    }

    /// Whether the server is stopping, and keeps its members in Redis until it leaves the cluster.
    pub(super) fn is_leaving(&self) -> bool {
        self.leaving.load(Ordering::Relaxed)
    }

    /// Has the server keep its members in Redis from now on, until it leaves the cluster.
    #[cfg(feature = "redis")]
    pub(super) fn leave(&self) {
        self.leaving.store(true, Ordering::Relaxed);
    }

    /// Whether the server has a place in the cluster, which it took with its first heartbeat.
    #[cfg(feature = "redis")]
    pub(super) fn is_registered(&self) -> bool {
        self.registered.load(Ordering::Relaxed)
    }

    /// A number for a subscriber that waits, which no other subscriber of this server has.
    pub(super) fn ticket(&self) -> u64 {
        self.tickets.fetch_add(1, Ordering::Relaxed)
    }

    /// Queues `op`, without waiting. Returns whether the queue had room for it. When it hadn't,
    /// the server sends its channels again later, and the caller lets a subscriber that waits in
    /// itself.
    #[must_use = "a subscriber whose `Join` isn't queued waits until the caller lets it in"]
    pub(super) fn queue(&self, op: Op) -> bool {
        let queued = self.queue_of(&op).try_send(op).is_ok();
        if !queued {
            self.stale.store(true, Ordering::Relaxed);
        }

        queued
    }

    /// Has the server share, as it does once it has reached Redis.
    #[cfg(test)]
    pub(super) fn share(&self) {
        self.sharing.store(true, Ordering::Relaxed);
    }

    /// The queue of the task that makes the changes of `op`'s channel.
    fn queue_of(&self, op: &Op) -> &mpsc::Sender<Op> {
        let mut hasher = std::hash::DefaultHasher::new();
        op.place().hash(&mut hasher);

        &self.queues[(hasher.finish() % self.queues.len() as u64) as usize]
    }
}

#[cfg(feature = "redis")]
pub(super) use self::redis::{Store, Timing, restart_key};

#[cfg(feature = "redis")]
mod redis {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use ::redis::Pipeline;
    use indexmap::IndexMap;
    use serde_json::{Map, Value, json};
    use tokio::sync::mpsc;
    use tokio::task::JoinHandle;
    use tokio::time::Instant;

    use super::{Member, Op, State, Welcome};
    use crate::redis::Connection;
    use crate::reverb::channel::{Channel, Kind, SocketId};
    use crate::reverb::cluster::Answer;
    use crate::reverb::scaling::{Envelope, Restart};
    use crate::reverb::{Log, Shared, TARGET, frame};

    /// How many changes a task takes from its queue at a time. It makes the changes of different
    /// channels together, and those of one channel in order.
    const BATCH: usize = 64;

    /// How long one change may take before the server stops sharing.
    const PATIENCE: Duration = Duration::from_secs(5);

    /// How many members a presence channel lists for a new subscriber. A larger channel still
    /// reports how many members it has.
    const MAX_LISTED: usize = 10_000;

    /// How many connections of a stopped server one script removes, so that cleaning up after a
    /// large server doesn't hold Redis up.
    const REAP_BUDGET: usize = 1024;

    /// How many scripts may clean up after one stopped server before the server leaves the rest
    /// for later.
    const MAX_REAPS: usize = 4096;

    /// How many cached events the server reads from Redis at a time.
    const CACHE_BATCH: usize = 256;

    /// When the server does what keeps the cluster's state right.
    #[derive(Clone, Copy, Debug)]
    pub(in crate::reverb) struct Timing {
        /// How often the server pushes its deadline back, reports its connections, and reads the
        /// other servers'.
        pub(in crate::reverb) heartbeat: Duration,
        /// How long after its last heartbeat the server counts as stopped.
        pub(in crate::reverb) node_ttl: Duration,
        /// How long the server has to have shared without a break before it cleans up after the
        /// servers that stopped. After an outage, every server's deadline has passed, and each
        /// gets this long to push its own back.
        pub(in crate::reverb) grace: Duration,
        /// How often the server sends its presence channels again, which also keeps their keys.
        pub(in crate::reverb) resync: Duration,
        /// How long Redis keeps the presence and server keys that nobody writes anymore.
        pub(in crate::reverb) key_ttl: Duration,
        /// How long Redis keeps a cache channel's latest event.
        pub(in crate::reverb) cache_ttl: Duration,
    }

    impl Default for Timing {
        fn default() -> Self {
            Self {
                heartbeat: Duration::from_secs(5),
                node_ttl: Duration::from_secs(15),
                grace: Duration::from_secs(15),
                resync: Duration::from_secs(10 * 60),
                key_ttl: Duration::from_secs(60 * 60),
                cache_ttl: Duration::from_secs(30 * 60),
            }
        }
    }

    /// Adds a connection to a member's connections, and removes one. The first connection adds the
    /// member to the list, and the last one removes them, which the script publishes for every
    /// server in the same step. `sweep` removes up to `budget` connections of the server `node`
    /// from the member lists of its `channels`, and returns how many of those channels are left.
    /// `k` holds the channel's keys:
    ///
    /// - `roster`, a hash of each member's `channel_data` by user ID.
    /// - `users`, a hash of each member's connection count and user ID as JSON, as `2:"7"`.
    /// - `conns`, a hash of one server's connections, each with its user ID.
    const MEMBERS: &str = r#"
local function announce(env, event, data, except)
  local message = { type = 'message', app_id = env.app, channels = { env.channel }, payload = { event = event, data = data } }
  if except then message.socket_id = except end
  redis.call('PUBLISH', env.pub, cjson.encode(message))
end

local function leave(k, env, socket)
  local user = redis.call('HGET', k.conns, socket)
  if not user then return end
  redis.call('HDEL', k.conns, socket)
  local entry = redis.call('HGET', k.users, user)
  if not entry then return end
  local at = string.find(entry, ':', 1, true)
  local count = tonumber(string.sub(entry, 1, at - 1)) - 1
  local id = string.sub(entry, at + 1)
  if count > 0 then
    redis.call('HSET', k.users, user, count .. ':' .. id)
  else
    redis.call('HDEL', k.users, user)
    redis.call('HDEL', k.roster, user)
    announce(env, 'pusher_internal:member_removed', '{"user_id":' .. id .. '}')
  end
end

local function join(k, env, socket, user, id, data)
  local was = redis.call('HGET', k.conns, socket)
  local entry = redis.call('HGET', k.users, user)
  if was == user and entry then return end
  if was and was ~= user then
    leave(k, env, socket)
    entry = redis.call('HGET', k.users, user)
  end
  redis.call('HSET', k.conns, socket, user)
  if entry then
    local at = string.find(entry, ':', 1, true)
    redis.call('HSET', k.users, user, (tonumber(string.sub(entry, 1, at - 1)) + 1) .. ':' .. string.sub(entry, at + 1))
  else
    redis.call('HSET', k.users, user, '1:' .. id)
    redis.call('HSET', k.roster, user, data)
    announce(env, 'pusher_internal:member_added', data, socket)
  end
end

local function sweep(channels, node, prefix, pub, budget)
  while budget > 0 do
    local ident = redis.call('SRANDMEMBER', channels)
    if not ident then break end
    local at = string.find(ident, ':', 1, true)
    local length = tonumber(string.sub(ident, 1, at - 1))
    local env = { pub = pub, app = string.sub(ident, at + 1, at + length), channel = string.sub(ident, at + length + 2) }
    local k = {
      roster = prefix .. 'presence:roster:' .. ident,
      users = prefix .. 'presence:users:' .. ident,
      conns = prefix .. 'presence:node:' .. node .. ':' .. ident,
    }
    local sockets = redis.call('HSCAN', k.conns, 0, 'COUNT', budget)[2]
    for i = 1, #sockets, 2 do leave(k, env, sockets[i]) end
    budget = budget - #sockets / 2 - 1
    if redis.call('EXISTS', k.conns) == 0 then redis.call('SREM', channels, ident) end
  end
  return redis.call('SCARD', channels)
end
"#;

    /// Adds a subscriber's connection to a presence channel's members, or removes it when the
    /// subscriber isn't a member, and returns the member count, the channel's cached event when
    /// it's a cache channel, and up to `limit` members.
    ///
    /// `KEYS`: `roster`, `users`, `conns`, the server's channels, the cached event.
    /// `ARGV`: the scaling channel, the application, the channel, the channel's name among the
    /// server's channels, the keys' lifetime, `limit`, the socket, whether it's a member, the
    /// member's user ID, their ID as JSON, their `channel_data`, whether the channel caches.
    const JOIN: &str = r"
local k = { roster = KEYS[1], users = KEYS[2], conns = KEYS[3] }
local env = { pub = ARGV[1], app = ARGV[2], channel = ARGV[3] }
if ARGV[8] == '1' then
  join(k, env, ARGV[7], ARGV[9], ARGV[10], ARGV[11])
  redis.call('SADD', KEYS[4], ARGV[4])
  for i = 1, 4 do redis.call('PEXPIRE', KEYS[i], ARGV[5]) end
else
  leave(k, env, ARGV[7])
  if redis.call('EXISTS', KEYS[3]) == 0 then redis.call('SREM', KEYS[4], ARGV[4]) end
end
local count = redis.call('HLEN', k.roster)
local limit = tonumber(ARGV[6])
local members
if count <= limit then
  members = redis.call('HGETALL', k.roster)
else
  members = redis.call('HSCAN', k.roster, 0, 'COUNT', limit)[2]
  while #members > limit * 2 do table.remove(members) end
end
local cached = false
if ARGV[12] == '1' then cached = redis.call('GET', KEYS[5]) end
return { count, cached, members }
";

    /// Removes a connection from a presence channel's members.
    ///
    /// `KEYS`: `roster`, `users`, `conns`, the server's channels.
    /// `ARGV`: the scaling channel, the application, the channel, the channel's name among the
    /// server's channels, the socket.
    const LEAVE: &str = r"
local k = { roster = KEYS[1], users = KEYS[2], conns = KEYS[3] }
local env = { pub = ARGV[1], app = ARGV[2], channel = ARGV[3] }
leave(k, env, ARGV[5])
if redis.call('EXISTS', KEYS[3]) == 0 then redis.call('SREM', KEYS[4], ARGV[4]) end
return 1
";

    /// Makes a presence channel's members on this server match the ones the server names: adds
    /// the connections Redis doesn't know, and removes those the server no longer has.
    ///
    /// `KEYS` and the first four `ARGV` are [`LEAVE`]'s. Then come the keys' lifetime, and each
    /// member connection's socket, user ID, ID as JSON, and `channel_data`.
    const SYNC: &str = r"
local k = { roster = KEYS[1], users = KEYS[2], conns = KEYS[3] }
local env = { pub = ARGV[1], app = ARGV[2], channel = ARGV[3] }
local here = {}
for i = 6, #ARGV, 4 do
  here[ARGV[i]] = true
  join(k, env, ARGV[i], ARGV[i + 1], ARGV[i + 2], ARGV[i + 3])
end
for _, socket in ipairs(redis.call('HKEYS', KEYS[3])) do
  if not here[socket] then leave(k, env, socket) end
end
if #ARGV > 5 then
  redis.call('SADD', KEYS[4], ARGV[4])
  for i = 1, 4 do redis.call('PEXPIRE', KEYS[i], ARGV[5]) end
else
  redis.call('SREM', KEYS[4], ARGV[4])
end
return 1
";

    /// Pushes the server's deadline back and reports its connections. Returns whether the
    /// deadline hadn't passed yet, each application's connections on the other servers that
    /// haven't stopped, some of the servers whose deadline has passed, and the latest request to
    /// restart.
    ///
    /// `KEYS`: the servers' deadlines, the latest request to restart, then each application's
    /// connections by server.
    /// `ARGV`: the server, how long until its deadline, the keys' lifetime, then the server's
    /// connections to each application.
    const HEARTBEAT: &str = r"
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local deadline = redis.call('ZSCORE', KEYS[1], ARGV[1])
redis.call('ZADD', KEYS[1], now + ARGV[2], ARGV[1])
redis.call('PEXPIRE', KEYS[1], ARGV[3])
local elsewhere = {}
for i = 3, #KEYS do
  redis.call('HSET', KEYS[i], ARGV[1], ARGV[i + 1])
  redis.call('PEXPIRE', KEYS[i], ARGV[3])
  local total = 0
  local counts = redis.call('HGETALL', KEYS[i])
  for j = 1, #counts, 2 do
    if counts[j] ~= ARGV[1] then
      local other = redis.call('ZSCORE', KEYS[1], counts[j])
      if not other then
        redis.call('HDEL', KEYS[i], counts[j])
      elseif tonumber(other) > now then
        total = total + tonumber(counts[j + 1])
      end
    end
  end
  elsewhere[#elsewhere + 1] = total
end
local alive = 0
if deadline and tonumber(deadline) > now then alive = 1 end
return { alive, elsewhere, redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, 16), redis.call('GET', KEYS[2]) }
";

    /// Removes up to `budget` connections of a server whose deadline has passed from the member
    /// lists. Returns how many of its channels are left, `0` once this call forgot the server,
    /// and `-1` when the server is back or another server forgot it.
    ///
    /// `KEYS`: the servers' deadlines, the stopped server's channels.
    /// `ARGV`: the stopped server, the prefix of every key, the scaling channel, `budget`.
    const REAP: &str = r"
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local deadline = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not deadline or tonumber(deadline) > now then return -1 end
local left = sweep(KEYS[2], ARGV[1], ARGV[2], ARGV[3], tonumber(ARGV[4]))
if left > 0 then return left end
if redis.call('ZREM', KEYS[1], ARGV[1]) == 0 then return -1 end
return 0
";

    /// Removes up to `budget` connections of this server, which is stopping, from the member
    /// lists, and then its deadline and its connection counts. Returns how many of its channels
    /// are left, `0` once the server has left the cluster.
    ///
    /// `KEYS`: the servers' deadlines, the server's channels, then each application's connections
    /// by server.
    /// `ARGV`: the server, the prefix of every key, the scaling channel, `budget`.
    const RETIRE: &str = r"
local left = sweep(KEYS[2], ARGV[1], ARGV[2], ARGV[3], tonumber(ARGV[4]))
if left > 0 then return left end
redis.call('ZREM', KEYS[1], ARGV[1])
for i = 3, #KEYS do redis.call('HDEL', KEYS[i], ARGV[1]) end
return 0
";

    // `REAP` and `RETIRE` build the keys of a stopped server's channels from their arguments,
    // rather than take each as one of `KEYS`. A Redis Cluster refuses that, and it can't serve the
    // subscription either, which is why a cluster connection is refused when the server starts.

    /// Publishes a question, and returns how many answers to wait for: as many as the subscribers
    /// that received it, but no more than the servers whose deadline hasn't passed.
    ///
    /// `KEYS`: the servers' deadlines. `ARGV`: the scaling channel, the question.
    const ASK: &str = r"
local receivers = redis.call('PUBLISH', ARGV[1], ARGV[2])
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local servers = redis.call('ZCOUNT', KEYS[1], '(' .. now, '+inf')
if servers < receivers then return servers end
return receivers
";

    fn script(body: &str) -> String {
        format!("{MEMBERS}{body}")
    }

    /// What the heartbeat script returns.
    struct Beat {
        /// Whether the server's deadline had passed, so another server may have removed its
        /// members.
        lapsed: bool,
        /// Each application's connections on the other servers.
        elsewhere: Vec<usize>,
        /// Servers whose deadline has passed.
        stopped: Vec<String>,
        /// The latest request to restart, if Redis still has one.
        restart: Option<Restart>,
    }

    /// The key of the latest request to restart the servers on the scaling channel `channel`.
    pub(in crate::reverb) fn restart_key(channel: &str) -> String {
        format!("{channel}:restart")
    }

    /// The cluster's state in Redis, under keys that start with the scaling channel's name, so
    /// two clusters that share a Redis server keep theirs apart.
    #[derive(Debug)]
    pub(in crate::reverb) struct Store {
        connection: Connection,
        /// The scaling channel, which the scripts publish members on.
        channel: String,
        prefix: String,
        /// The server's number, which starts its socket IDs.
        node: String,
        timing: Timing,
    }

    /// A channel's name in its keys, such as `6:my-app:presence-room`. The application's length
    /// comes first, so no two channels share a name whatever their applications are called.
    fn ident(app: &str, channel: &str) -> String {
        format!("{}:{app}:{channel}", app.len())
    }

    /// The application and channel that `ident` names.
    fn place(ident: &str) -> Option<(&str, &str)> {
        let (length, rest) = ident.split_once(':')?;
        let length: usize = length.parse().ok()?;
        let app = rest.get(..length)?;

        Some((app, rest.get(length..)?.strip_prefix(':')?))
    }

    fn milliseconds(duration: Duration) -> u64 {
        u64::try_from(duration.as_millis()).unwrap_or(u64::MAX).max(1)
    }

    impl Store {
        pub(in crate::reverb) fn new(connection: Connection, channel: &str, node: u64, timing: Timing) -> Self {
            Self {
                connection,
                channel: channel.to_owned(),
                prefix: format!("{channel}:"),
                node: node.to_string(),
                timing,
            }
        }

        fn key(&self, kind: &str, ident: &str) -> String {
            format!("{}{kind}:{ident}", self.prefix)
        }

        /// The keys of a presence channel: its members, their connection counts, this server's
        /// connections to it, and this server's channels.
        fn presence(&self, ident: &str) -> [String; 4] {
            [
                self.key("presence:roster", ident),
                self.key("presence:users", ident),
                format!("{}presence:node:{}:{ident}", self.prefix, self.node),
                self.channels(&self.node),
            ]
        }

        /// The key of the presence channels that the server `node` has members on.
        fn channels(&self, node: &str) -> String {
            format!("{}node:{node}:presence", self.prefix)
        }

        fn nodes(&self) -> String {
            format!("{}nodes", self.prefix)
        }

        /// Publishes the question `message`, and returns how many answers to wait for: the
        /// subscribers that received it, or the servers that are alive when there are fewer of
        /// them and this server is `sharing`, so it's one of them. `None` when the publish fails.
        pub(in crate::reverb) async fn ask(&self, message: &str, sharing: bool) -> Option<usize> {
            let asking = async {
                if sharing {
                    self.connection
                        .eval::<usize>(ASK)
                        .key(self.nodes())
                        .arg(&self.channel)
                        .arg(message)
                        .await
                } else {
                    self.connection
                        .command::<usize>("PUBLISH")
                        .arg(&self.channel)
                        .arg(message)
                        .await
                }
            };

            tokio::time::timeout(PATIENCE, asking).await.ok()?.ok()
        }

        /// Publishes `message` on the scaling channel now, ahead of the messages that wait to be
        /// published. Returns whether Redis took it.
        async fn publish(&self, message: &str) -> bool {
            let publishing = self
                .connection
                .command::<usize>("PUBLISH")
                .arg(&self.channel)
                .arg(message);

            matches!(tokio::time::timeout(PATIENCE, publishing).await, Ok(Ok(_)))
        }

        /// Adds to `pipeline` the commands that remember `envelope`'s event as the latest of each
        /// cache channel it's for. Returns whether it added any.
        ///
        /// Only the events an application publishes are remembered for the cluster. A client event
        /// stays in the memory of the servers that deliver it, since any subscriber could
        /// otherwise fill Redis with channels of its own naming.
        pub(in crate::reverb) fn remember(&self, pipeline: &mut Pipeline, envelope: &Envelope) -> bool {
            let Envelope::Message {
                app_id,
                channels,
                payload,
                ..
            } = envelope
            else {
                return false;
            };
            // Cache channels replay the application's events, not the server's own...
            let internal = payload
                .get("event")
                .and_then(Value::as_str)
                .is_none_or(|event| event.starts_with("pusher_internal:"));
            let mut remembered = false;
            for channel in channels
                .iter()
                .filter(|channel| !internal && Channel::is_cache(channel))
            {
                let mut event = payload.clone();
                event.insert("channel".into(), channel.as_str().into());
                pipeline
                    .cmd("SET")
                    .arg(self.key("cache", &ident(app_id, channel)))
                    .arg(frame::json(&event))
                    .arg("PX")
                    .arg(milliseconds(self.timing.cache_ttl))
                    .ignore();
                remembered = true;
            }

            remembered
        }

        /// Sets the `cache` of each cache channel in `answer` to the event Redis remembers, which
        /// is the same whichever server answers. Leaves the answer as the servers gave it when
        /// Redis fails.
        async fn cached(&self, app: &str, answer: &mut Answer) {
            let names: Vec<String> = answer
                .channels
                .keys()
                .filter(|name| Channel::is_cache(name))
                .cloned()
                .collect();
            for names in names.chunks(CACHE_BATCH) {
                let keys: Vec<String> = names.iter().map(|name| self.key("cache", &ident(app, name))).collect();
                let Ok(Ok(events)) = tokio::time::timeout(
                    PATIENCE,
                    self.connection.command::<Vec<Option<String>>>("MGET").arg(keys),
                )
                .await
                else {
                    return;
                };
                for (name, event) in names.iter().zip(events) {
                    if let Some(details) = answer.channels.get_mut(name) {
                        details.remember(event.and_then(|event| serde_json::from_str(&event).ok()));
                    }
                }
            }
        }

        /// What the cluster knows of `channel` for the subscriber `socket`, once the subscriber
        /// is among the channel's members when it's one.
        async fn join(
            &self,
            app: &str,
            channel: &str,
            socket: &SocketId,
            member: Option<&Member>,
        ) -> crate::Result<Welcome> {
            let ident = ident(app, channel);
            let cache = self.key("cache", &ident);
            if Channel::kind_of(channel) != Kind::Presence {
                let cached = self.connection.command::<Option<String>>("GET").arg(cache).await?;

                return Ok(Welcome { roster: None, cached });
            }

            let (count, cached, members): (usize, Option<String>, Vec<String>) = self
                .connection
                .eval(&script(JOIN))
                .key(self.presence(&ident).as_slice())
                .key(cache)
                .arg(&self.channel)
                .arg(app)
                .arg(channel)
                .arg(&ident)
                .arg(milliseconds(self.timing.key_ttl))
                .arg(MAX_LISTED)
                .arg(socket.as_str())
                .arg(u8::from(member.is_some()))
                .arg(member.map_or("", |member| &member.user))
                .arg(member.map_or("", |member| &member.id))
                .arg(member.map_or("", |member| &member.data))
                .arg(u8::from(Channel::is_cache(channel)))
                .await?;

            Ok(Welcome {
                roster: Some(roster(count, &members)),
                cached,
            })
        }

        async fn leave(&self, app: &str, channel: &str, socket: &SocketId) -> crate::Result<()> {
            let ident = ident(app, channel);
            let _: i64 = self
                .connection
                .eval(&script(LEAVE))
                .key(self.presence(&ident).as_slice())
                .arg(&self.channel)
                .arg(app)
                .arg(channel)
                .arg(&ident)
                .arg(socket.as_str())
                .await?;

            Ok(())
        }

        async fn sync(&self, app: &str, channel: &str, members: &[(SocketId, Member)]) -> crate::Result<()> {
            let ident = ident(app, channel);
            let mut script = self
                .connection
                .eval::<i64>(&script(SYNC))
                .key(self.presence(&ident).as_slice())
                .arg(&self.channel)
                .arg(app)
                .arg(channel)
                .arg(&ident)
                .arg(milliseconds(self.timing.key_ttl));
            for (socket, member) in members {
                script = script
                    .arg(socket.as_str())
                    .arg(&member.user)
                    .arg(&member.id)
                    .arg(&member.data);
            }
            script.await?;

            Ok(())
        }

        async fn heartbeat(&self, shared: &Shared) -> crate::Result<Beat> {
            let mut script = self
                .connection
                .eval::<(u8, Vec<usize>, Vec<String>, Option<String>)>(HEARTBEAT)
                .key(self.nodes())
                .key(restart_key(&self.channel))
                .arg(&self.node)
                .arg(milliseconds(self.timing.node_ttl))
                .arg(milliseconds(self.timing.key_ttl));
            for app in &shared.apps {
                script = script
                    .key(self.key("connections", &app.settings.id))
                    .arg(app.open_connections());
            }
            let (alive, elsewhere, stopped, restart) = script.await?;

            Ok(Beat {
                lapsed: alive == 0,
                elsewhere,
                stopped,
                restart: restart.and_then(|restart| serde_json::from_str(&restart).ok()),
            })
        }

        /// Takes this server, which has stopped, out of the cluster: removes its connections
        /// from the member lists, then its deadline and its connection counts. Returns whether
        /// it left nothing behind.
        pub(in crate::reverb) async fn retire(&self, shared: &Shared) -> crate::Result<bool> {
            for _ in 0..MAX_REAPS {
                let mut script = self
                    .connection
                    .eval::<i64>(&script(RETIRE))
                    .key(self.nodes())
                    .key(self.channels(&self.node));
                for app in &shared.apps {
                    script = script.key(self.key("connections", &app.settings.id));
                }
                let left = script
                    .arg(&self.node)
                    .arg(&self.prefix)
                    .arg(&self.channel)
                    .arg(REAP_BUDGET)
                    .await?;
                if left <= 0 {
                    return Ok(true);
                }
            }

            Ok(false)
        }

        /// Removes the members of the stopped server `node`. Returns whether this server was the
        /// one to finish.
        async fn reap(&self, node: &str) -> crate::Result<bool> {
            for _ in 0..MAX_REAPS {
                let left: i64 = self
                    .connection
                    .eval(&script(REAP))
                    .key(self.nodes())
                    .key(self.channels(node))
                    .arg(node)
                    .arg(&self.prefix)
                    .arg(&self.channel)
                    .arg(REAP_BUDGET)
                    .await?;
                if left <= 0 {
                    return Ok(left == 0);
                }
            }

            Ok(false)
        }

        /// Does `op` in Redis while the server shares. A subscriber that waits is let in either
        /// way, with what the server itself knows when Redis can't say.
        async fn apply(&self, shared: &Shared, state: &State, op: Op) {
            match op {
                Op::Join {
                    app,
                    channel,
                    socket,
                    ticket,
                    member,
                } => {
                    let Some(app) = shared.app_by_id(&app) else {
                        return;
                    };
                    let welcome = if state.is_sharing() {
                        let joining = self.join(&app.settings.id, &channel, &socket, member.as_ref());
                        match tokio::time::timeout(PATIENCE, joining).await {
                            Ok(Ok(welcome)) => Some(welcome),
                            Ok(Err(_)) | Err(_) => {
                                state.lost(&shared.log);
                                None
                            }
                        }
                    } else {
                        None
                    };
                    app.settle(&channel, &socket, ticket, welcome);
                }
                Op::Leave { app, channel, socket } => {
                    self.change(shared, state, self.leave(&app, &channel, &socket)).await;
                }
                // A server that's stopping keeps its members in Redis until it leaves the cluster...
                Op::Sync { .. } if state.is_leaving() => {}
                Op::Sync { app, channel } => {
                    // The members as they are now, which the changes still waiting leave as they are...
                    let members = shared.app_by_id(&app).map(|app| app.members_of(&channel));
                    self.change(
                        shared,
                        state,
                        self.sync(&app, &channel, members.as_deref().unwrap_or_default()),
                    )
                    .await;
                }
            }
        }

        /// Makes a change while the server shares. A change the server skips or fails leaves
        /// Redis behind, until the server sends its channels again.
        async fn change(&self, shared: &Shared, state: &State, change: impl Future<Output = crate::Result<()>>) {
            if !state.is_sharing() {
                state.stale.store(true, Ordering::Relaxed);
            } else if !matches!(tokio::time::timeout(PATIENCE, change).await, Ok(Ok(()))) {
                state.lost(&shared.log);
            }
        }
    }

    /// A presence channel's member list as `subscription_succeeded` carries it, from the
    /// `members` Redis lists as each member's user ID and `channel_data` in turn. `count` may be
    /// more than the members listed.
    fn roster(count: usize, members: &[String]) -> String {
        let mut ids = Vec::new();
        let mut hash = Map::new();
        for [user, data] in members.as_chunks().0 {
            let Ok(mut data) = serde_json::from_str::<Map<String, Value>>(data) else {
                continue;
            };
            ids.extend(data.remove("user_id"));
            let info = data.remove("user_info").filter(|info| !info.is_null());
            hash.insert(user.clone(), info.unwrap_or_else(|| json!({})));
        }

        frame::json(&json!({ "presence": { "count": count, "ids": ids, "hash": hash } }))
    }

    impl State {
        /// Makes the server's changes in `store`, and keeps the server's place in the cluster,
        /// until the server stops. Returns the tasks that make the changes, and the one that keeps
        /// the server's place.
        pub(in crate::reverb) fn start(
            self: &Arc<Self>,
            shared: &Arc<Shared>,
            store: Arc<Store>,
            waiting: Vec<mpsc::Receiver<Op>>,
        ) -> (Vec<JoinHandle<()>>, JoinHandle<()>) {
            shared.log.scaling(|scaling| scaling.sharing(false));
            // The HTTP API reads cached events through the handle every application holds...
            let _ = self.store.set(Arc::clone(&store));
            let workers = waiting
                .into_iter()
                .map(|ops| tokio::spawn(work(Arc::clone(shared), Arc::clone(self), Arc::clone(&store), ops)))
                .collect();

            (workers, tokio::spawn(keep(Arc::clone(shared), Arc::clone(self), store)))
        }

        /// Stops sharing, since Redis failed or the server isn't subscribed, until the server has
        /// reached Redis again.
        fn lost(&self, log: &Log) {
            self.stale.store(true, Ordering::Relaxed);
            if self.sharing.swap(false, Ordering::Relaxed) {
                log.scaling(|scaling| scaling.sharing(false));
                tracing::warn!(
                    target: TARGET,
                    "Reverb can't share its presence members, cache channels, and connection count, so it keeps its own"
                );
            }
        }

        /// Publishes `message` for every server now. Returns whether Redis took it.
        pub(in crate::reverb) async fn publish(&self, message: &str) -> bool {
            match self.store.get() {
                Some(store) => store.publish(message).await,
                None => false,
            }
        }

        /// Reads the `cache` of the cache channels in `answer` from Redis, while the server
        /// shares.
        pub(in crate::reverb) async fn cached(&self, app: &str, answer: &mut Answer) {
            if let Some(store) = self.store.get().filter(|_| self.is_sharing()) {
                store.cached(app, answer).await;
            }
        }
    }

    /// Makes the changes `ops` in Redis until the server stops, and then the ones that still
    /// wait. The server's connections have closed by then, so no more changes follow.
    async fn work(shared: Arc<Shared>, state: Arc<State>, store: Arc<Store>, mut ops: mpsc::Receiver<Op>) {
        let mut shutdown = shared.shutdown.subscribe();
        let mut batch = Vec::with_capacity(BATCH);
        let mut stopping = false;

        loop {
            if stopping {
                while batch.len() < BATCH
                    && let Ok(op) = ops.try_recv()
                {
                    batch.push(op);
                }
                if batch.is_empty() {
                    return;
                }
            } else {
                tokio::select! {
                    biased;
                    _ = shutdown.wait_for(|stopped| *stopped) => {
                        stopping = true;
                        continue;
                    }
                    received = ops.recv_many(&mut batch, BATCH) => if received == 0 {
                        return;
                    },
                }
            }

            let mut channels = IndexMap::<(String, String), Vec<Op>>::new();
            for op in batch.drain(..) {
                let (app, channel) = op.place();
                channels
                    .entry((app.to_owned(), channel.to_owned()))
                    .or_default()
                    .push(op);
            }
            let (shared, state, store) = (&*shared, &*state, &*store);
            futures_util::future::join_all(channels.into_values().map(|ops| async move {
                for op in ops {
                    store.apply(shared, state, op).await;
                }
            }))
            .await;
        }
    }

    /// Keeps the server's place in the cluster until the server stops: pushes its deadline back,
    /// shares its connection count, sends its channels again when Redis may have missed a change,
    /// and cleans up after the servers that stopped.
    ///
    /// It also asks the server to restart when Redis has a request to that the server hasn't seen.
    /// The request Redis had when the server first read it came before the server started, or
    /// reached the server over the scaling channel already.
    async fn keep(shared: Arc<Shared>, state: Arc<State>, store: Arc<Store>) {
        let mut shutdown = shared.shutdown.subscribe();
        let mut subscription = shared.subscribed.subscribe();
        // Whether the outage that's going on has logged why the server can't reach Redis...
        let mut explained = false;
        let mut sharing_since = Instant::now();
        let mut synced = Instant::now();
        // When the latest request to restart that the server has read was made, `0` when Redis had none...
        let mut restarted: Option<u64> = None;

        loop {
            let subscribed = *subscription.borrow_and_update() == Some(true);
            // A server that isn't subscribed wouldn't hear who joins and leaves, so it stops sharing at once...
            if !subscribed {
                state.lost(&shared.log);
            }
            // A server that stops doesn't wait for a heartbeat that Redis is slow to answer...
            let beat = tokio::select! {
                biased;
                _ = shutdown.wait_for(|stopped| *stopped) => return,
                beat = tokio::time::timeout(PATIENCE, store.heartbeat(&shared)) => beat,
            };
            let beat = match beat {
                Ok(beat) => beat,
                Err(_) => Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into()),
            };
            if let Ok(beat) = &beat {
                state.registered.store(true, Ordering::Relaxed);
                match (restarted, beat.restart) {
                    (None, restart) => restarted = Some(restart.map_or(0, |restart| restart.at)),
                    (Some(seen), Some(restart)) if restart.at != seen => {
                        restarted = Some(restart.at);
                        shared.restart(restart);
                    }
                    _ => {}
                }
            }
            match beat {
                Ok(beat) if subscribed => {
                    explained = false;
                    let mut total = 0;
                    for (app, elsewhere) in shared.apps.iter().zip(beat.elsewhere) {
                        app.set_elsewhere(elsewhere);
                        total += elsewhere;
                    }
                    shared.log.scaling(|scaling| scaling.elsewhere(total));
                    if !state.sharing.swap(true, Ordering::Relaxed) {
                        sharing_since = Instant::now();
                        state.stale.store(true, Ordering::Relaxed);
                        shared.log.scaling(|scaling| scaling.sharing(true));
                        tracing::info!(
                            target: TARGET,
                            "Reverb is sharing its presence members, cache channels, and connection count with the cluster"
                        );
                    }
                    if beat.lapsed {
                        state.stale.store(true, Ordering::Relaxed);
                    }
                    if (state.stale.swap(false, Ordering::Relaxed) || synced.elapsed() >= store.timing.resync)
                        && resync(&shared, &state, &store).await
                    {
                        synced = Instant::now();
                    }
                    if sharing_since.elapsed() >= store.timing.grace {
                        for node in beat.stopped.iter().filter(|node| **node != store.node) {
                            if let Ok(Ok(true)) = tokio::time::timeout(PATIENCE, store.reap(node)).await {
                                shared.log.scaling(|scaling| scaling.reaped());
                                tracing::info!(
                                    target: TARGET,
                                    "Reverb removed the presence members of a server that stopped"
                                );
                            }
                        }
                    }
                }
                beat => {
                    for app in &shared.apps {
                        app.set_elsewhere(0);
                    }
                    shared.log.scaling(|scaling| scaling.elsewhere(0));
                    state.lost(&shared.log);
                    if let Err(error) = beat
                        && !std::mem::replace(&mut explained, true)
                    {
                        crate::foundation::telemetry::logging(&error, || {
                            tracing::warn!(
                                target: TARGET,
                                %error,
                                "Reverb couldn't reach Redis to share its state, so it keeps trying"
                            );
                        });
                    }
                }
            }

            tokio::select! {
                biased;
                _ = shutdown.wait_for(|stopped| *stopped) => return,
                () = tokio::time::sleep(store.timing.heartbeat) => {}
                _ = subscription.changed() => {}
            }
        }
    }

    /// Queues every presence channel that this server has members on, or that Redis says it
    /// has, for its members to be sent again. Returns whether it queued them all.
    async fn resync(shared: &Shared, state: &State, store: &Store) -> bool {
        let known = tokio::time::timeout(
            PATIENCE,
            store
                .connection
                .command::<Vec<String>>("SMEMBERS")
                .arg(store.channels(&store.node)),
        );
        let Ok(Ok(known)) = known.await else {
            state.stale.store(true, Ordering::Relaxed);
            return false;
        };
        let mut channels: HashSet<(String, String)> = known
            .iter()
            .filter_map(|ident| place(ident))
            .map(|(app, channel)| (app.to_owned(), channel.to_owned()))
            .collect();
        for app in &shared.apps {
            channels.extend(
                app.presence_channels()
                    .into_iter()
                    .map(|channel| (app.settings.id.clone(), channel)),
            );
        }

        for (app, channel) in channels {
            let op = Op::Sync { app, channel };
            // A queue that stays full keeps the rest for the next heartbeat...
            let queued = tokio::time::timeout(store.timing.heartbeat, state.queue_of(&op).send(op));
            if !matches!(queued.await, Ok(Ok(()))) {
                state.stale.store(true, Ordering::Relaxed);
                return false;
            }
        }

        true
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn a_channels_name_in_its_keys_names_one_application_and_channel() {
            assert_eq!(ident("my-app", "presence-room"), "6:my-app:presence-room");
            for (app, channel) in [
                ("my-app", "presence-room"),
                ("a:b", "c"),
                ("a", "b:c"),
                ("é", ""),
                ("", ":"),
            ] {
                assert_eq!(place(&ident(app, channel)), Some((app, channel)));
            }
            assert_ne!(ident("a:b", "c"), ident("a", "b:c"));
            for broken in ["", "presence-room", "9:app:room", "x:app:room", "3:approom"] {
                assert_eq!(place(broken), None, "{broken}");
            }
        }

        #[test]
        fn lists_each_member_with_their_id_and_info() {
            let members = [
                "7".to_owned(),
                r#"{"user_id":7,"user_info":{"name":"Taylor"}}"#.to_owned(),
                "9".to_owned(),
                r#"{"user_id":"9","user_info":null}"#.to_owned(),
            ];

            assert_eq!(
                serde_json::from_str::<Value>(&roster(2, &members)).unwrap(),
                json!({ "presence": { "count": 2, "ids": [7, "9"], "hash": { "7": { "name": "Taylor" }, "9": {} } } })
            );
        }
    }
}
