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
//! repeating a change does nothing. A server can therefore [send a channel's members
//! again](Repair) whenever it may have missed a change to it: the one channel whose queue was
//! full, and all of them after an outage and every few minutes regardless. Channels wait to be
//! repaired apart from the members who join and leave, whose room they never take.
//!
//! A task makes every change it has waiting for a channel in one step, of which only each
//! connection's last one counts, and reads the member list once for all of the channel's new
//! subscribers. The subscribers of cache channels that aren't presence channels wait for their
//! event apart from all of that.
//!
//! Each server also keeps a deadline in Redis that it pushes back every few seconds, on a task
//! that does nothing else, and only while it's subscribed to the scaling channel. A server
//! whose deadline has passed has stopped, or hears nothing of the cluster, and the others remove
//! its connections from the member lists. A script removes each connection and publishes the `member_removed` it causes as one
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

use std::collections::HashMap;
use std::hash::{Hash as _, Hasher as _};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::mpsc;

use super::channel::SocketId;

/// How many changes may wait for each of the tasks that make them in Redis. A server that's
/// further behind lets new subscribers in with what it knows itself, and sends the channel's
/// members again later.
const QUEUE_CAPACITY: usize = 4096;

/// How many channels may wait for each task to repair them. They wait apart from the changes, so
/// repairing channels never takes the room of the members who join and leave.
const REPAIR_CAPACITY: usize = 1024;

/// How many subscribers of cache channels may wait for their channel's latest event. They wait
/// apart from the changes to presence channels, which anyone who subscribes to public cache
/// channels so can't hold up.
pub(super) const LOOKUP_CAPACITY: usize = 4096;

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

/// A member whose last connection on this server left, when that connection was announced by this
/// server rather than through Redis, which may never have heard of it.
#[derive(Debug)]
#[cfg_attr(
    not(feature = "redis"),
    expect(dead_code, reason = "only a Redis connection keeps the member list")
)]
pub(super) struct Departed {
    /// The user ID as [`user_key`](super::channel::user_key) compares it.
    pub(super) user: String,
    /// The user ID as JSON, which `member_removed` carries.
    pub(super) id: String,
}

/// A change to what the cluster knows of the presence channel `channel` of the application `app`.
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
    /// The presence member's connection `socket` unsubscribed or closed. When Redis doesn't know
    /// the connection, and nobody else is the member `departed`, the member has left. A
    /// connection that's `held` stays in Redis when Redis does know it, since its server is
    /// stopping and removes its connections as it leaves the cluster.
    Leave {
        app: String,
        channel: String,
        socket: SocketId,
        departed: Option<Departed>,
        held: bool,
    },
    /// The channel waits to be [repaired](Repair).
    Repair { app: String, channel: String },
}

impl Op {
    fn place(&self) -> (&str, &str) {
        match self {
            Self::Join { app, channel, .. } | Self::Leave { app, channel, .. } | Self::Repair { app, channel } => {
                (app, channel)
            }
        }
    }
}

/// A subscriber of a cache channel that isn't a presence channel, which waits under `ticket` for
/// the event Redis remembers for the channel.
#[derive(Debug)]
#[cfg_attr(
    not(feature = "redis"),
    expect(dead_code, reason = "only a Redis connection remembers the events")
)]
pub(super) struct Lookup {
    pub(super) app: String,
    pub(super) channel: String,
    pub(super) socket: SocketId,
    pub(super) ticket: u64,
}

/// What the cluster knows of a channel, for a subscriber that waited for it.
#[derive(Debug)]
pub(super) struct Welcome {
    /// A presence channel's member list, as the `data` of `subscription_succeeded`.
    pub(super) roster: Option<String>,
    /// A cache channel's latest event.
    pub(super) cached: Option<String>,
}

/// What has to be put right about one presence channel. A channel is repaired on its own, so a
/// change the server couldn't make for one channel costs the others nothing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Repair {
    /// Redis may have missed a connection that joined or left, so the server sends it the
    /// channel's members again.
    pub(super) sync: bool,
    /// The server's subscribers may have missed a member who joined or left, so they receive the
    /// member list again.
    pub(super) refresh: bool,
    /// Whether the channel's task has been asked to repair it.
    queued: bool,
}

impl Repair {
    pub(super) const SYNC: Self = Self {
        sync: true,
        refresh: false,
        queued: false,
    };
    #[cfg_attr(
        not(feature = "redis"),
        expect(dead_code, reason = "only a server that scales drops messages")
    )]
    pub(super) const REFRESH: Self = Self {
        sync: false,
        refresh: true,
        queued: false,
    };
}

/// What waits for the tasks that keep the cluster's state.
#[derive(Debug)]
#[cfg_attr(
    not(feature = "redis"),
    expect(dead_code, reason = "only a Redis connection makes the changes")
)]
pub(super) struct Pending {
    /// The members who join and leave, for each task that makes those changes.
    pub(super) ops: Vec<mpsc::Receiver<Op>>,
    /// The channels to repair, for each of the same tasks.
    pub(super) repairs: Vec<mpsc::Receiver<Op>>,
    /// The subscribers that wait for a cache channel's latest event.
    pub(super) lookups: mpsc::Receiver<Lookup>,
}

/// The server's side of what the cluster shares: whether it's sharing, and the changes that wait
/// to be made in Redis.
#[derive(Debug)]
pub(super) struct State {
    /// Whether the server reads and writes the cluster's state, rather than keep its own.
    sharing: AtomicBool,
    /// Whether Redis may have missed changes to any of the server's channels, as it does during
    /// an outage, so the server has to send all of them again.
    #[cfg(feature = "redis")]
    stale: AtomicBool,
    /// The channels that wait to be repaired.
    repairs: Mutex<HashMap<(String, String), Repair>>,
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
    /// The channels each of those tasks has to repair, which it does between the channel's
    /// changes.
    repairing: Vec<mpsc::Sender<Op>>,
    lookups: mpsc::Sender<Lookup>,
    /// How many times the server has started to share, which tells one stretch of sharing from
    /// the next.
    #[cfg(feature = "redis")]
    stretch: AtomicU64,
    /// The servers whose deadline had passed at the last heartbeat.
    #[cfg(feature = "redis")]
    stopped: Mutex<Vec<String>>,
    /// Wakes the task that repairs channels and cleans up after stopped servers, after each
    /// heartbeat.
    #[cfg(feature = "redis")]
    beat: tokio::sync::Notify,
    /// The member lists the server is reading for its own subscribers, by the key that marks
    /// where among the scaling channel's messages Redis read each.
    #[cfg(feature = "redis")]
    rosters: Mutex<HashMap<String, redis::Reading>>,
    #[cfg(feature = "redis")]
    store: std::sync::OnceLock<Arc<redis::Store>>,
}

impl State {
    /// A server's state, with a task's worth of changes to make for every other CPU.
    pub(super) fn new() -> (Arc<Self>, Pending) {
        let cpus = std::thread::available_parallelism().map_or(4, usize::from);
        let tasks = (cpus / 2).clamp(1, MAX_WORKERS);
        let (queues, ops) = (0..tasks).map(|_| mpsc::channel(QUEUE_CAPACITY)).unzip();
        let (repairing, repairs) = (0..tasks).map(|_| mpsc::channel(REPAIR_CAPACITY)).unzip();
        let (lookups, looked_up) = mpsc::channel(LOOKUP_CAPACITY);
        let state = Self {
            sharing: AtomicBool::new(false),
            #[cfg(feature = "redis")]
            stale: AtomicBool::new(false),
            repairs: Mutex::default(),
            #[cfg(feature = "redis")]
            registered: AtomicBool::new(false),
            leaving: AtomicBool::new(false),
            tickets: AtomicU64::new(1),
            queues,
            repairing,
            lookups,
            #[cfg(feature = "redis")]
            stretch: AtomicU64::new(0),
            #[cfg(feature = "redis")]
            stopped: Mutex::default(),
            #[cfg(feature = "redis")]
            beat: tokio::sync::Notify::new(),
            #[cfg(feature = "redis")]
            rosters: Mutex::default(),
            #[cfg(feature = "redis")]
            store: std::sync::OnceLock::new(),
        };
        let pending = Pending {
            ops,
            repairs,
            lookups: looked_up,
        };

        (Arc::new(state), pending)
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

    /// Queues a member's connection that joined or left, without waiting. Returns whether the
    /// queue had room for it. When it hadn't, the server sends that channel's members again
    /// later, and the caller lets a subscriber that waits in itself.
    #[must_use = "a subscriber whose `Join` isn't queued waits until the caller lets it in"]
    pub(super) fn queue(&self, op: Op) -> bool {
        let Err(refused) = self.queues[self.task_of(op.place())].try_send(op) else {
            return true;
        };
        let op = refused.into_inner();
        let (app, channel) = op.place();
        self.repair(app, channel, Repair::SYNC);

        false
    }

    /// Queues a subscriber that waits for a cache channel's latest event, without waiting.
    /// Returns whether the queue had room for it.
    #[must_use = "a subscriber whose `Lookup` isn't queued waits until the caller lets it in"]
    pub(super) fn look_up(&self, lookup: Lookup) -> bool {
        self.lookups.try_send(lookup).is_ok()
    }

    /// Notes what has to be put right about `channel`, and asks the channel's task to, unless
    /// it's been asked already. A task that has no room to be asked is asked again after the next
    /// heartbeat.
    pub(super) fn repair(&self, app: &str, channel: &str, repair: Repair) {
        let mut repairs = self.repairs.lock().unwrap_or_else(PoisonError::into_inner);
        let waiting = repairs.entry((app.to_owned(), channel.to_owned())).or_default();
        waiting.sync |= repair.sync;
        waiting.refresh |= repair.refresh;
        if !waiting.queued {
            waiting.queued = self.ask(app, channel);
        }
    }

    /// Asks the task of `channel` to repair it. Returns whether the task had room to be asked.
    fn ask(&self, app: &str, channel: &str) -> bool {
        let repair = Op::Repair {
            app: app.to_owned(),
            channel: channel.to_owned(),
        };

        self.repairing[self.task_of((app, channel))].try_send(repair).is_ok()
    }

    /// Has the server share, as it does once it has reached Redis.
    #[cfg(test)]
    pub(super) fn share(&self) {
        self.sharing.store(true, Ordering::Relaxed);
    }

    /// Has the server keep its own state for a moment, as it does while it can't reach Redis,
    /// without having it send its channels again afterwards.
    #[cfg(test)]
    pub(super) fn set_sharing(&self, sharing: bool) {
        self.sharing.store(sharing, Ordering::Relaxed);
    }

    /// What `channel` waits to have put right, if anything.
    #[cfg(test)]
    pub(super) fn waiting_repair(&self, app: &str, channel: &str) -> Option<Repair> {
        let repairs = self.repairs.lock().unwrap_or_else(PoisonError::into_inner);

        repairs.get(&(app.to_owned(), channel.to_owned())).copied()
    }

    /// Which task makes the changes of the channel at `place`.
    fn task_of(&self, place: (&str, &str)) -> usize {
        let mut hasher = std::hash::DefaultHasher::new();
        place.hash(&mut hasher);

        (hasher.finish() % self.queues.len() as u64) as usize
    }
}

#[cfg(feature = "redis")]
pub(super) use self::redis::{Store, Timing, restart_key};

#[cfg(feature = "redis")]
mod redis {
    use std::collections::HashSet;
    use std::sync::atomic::Ordering;
    use std::sync::{Arc, LazyLock, PoisonError};
    use std::time::Duration;

    use ::redis::Pipeline;
    use indexmap::IndexMap;
    use serde_json::{Map, Value, json};
    use tokio::sync::{mpsc, oneshot};
    use tokio::task::JoinHandle;
    use tokio::time::Instant;

    use super::{Lookup, Member, Op, Pending, Repair, State, Welcome};
    use crate::redis::Connection;
    use crate::reverb::app::App;
    use crate::reverb::channel::{Channel, SocketId};
    use crate::reverb::cluster::Answer;
    use crate::reverb::scaling::{Envelope, Restart, Restarts};
    use crate::reverb::{Log, Shared, TARGET, frame};

    /// How many changes a task takes from its queue at a time. It makes the changes of different
    /// channels together, and those of one channel in order.
    const BATCH: usize = 64;

    /// How many channels a task repairs along with each round of its changes.
    const REPAIRS: usize = 8;

    /// How long one change may take before the server stops sharing.
    const PATIENCE: Duration = Duration::from_secs(5);

    /// How many members a presence channel lists for a new subscriber, unless the application
    /// [says](crate::config::reverb::App::max_listed_members). A larger channel still reports how
    /// many members it has.
    const MAX_LISTED: usize = 10_000;

    /// How many connections of a stopped server one script removes, so that cleaning up after a
    /// large server doesn't hold Redis up.
    const REAP_BUDGET: usize = 1024;

    /// How many scripts may clean up after one stopped server before the server leaves the rest
    /// for later.
    const MAX_REAPS: usize = 4096;

    /// How many cached events the server reads from Redis at a time.
    const CACHE_BATCH: usize = 256;

    /// How long Redis may take to say its time for the answer to tell, to that precision, when
    /// the server started on Redis's clock.
    const PROMPT: Duration = Duration::from_millis(10);

    /// How long the task that delivers a channel's messages waits at the mark of a member list
    /// for the list itself, which Redis answers with over another connection. Normally the list
    /// is there first.
    /// The task delivers nothing else while it waits, to any of its channels, so it doesn't wait
    /// long, and has the list read again when it isn't there by then.
    const MARK_WAITS: Duration = Duration::from_millis(250);

    /// How long the server expects the mark of a member list it's reading. A mark that hasn't
    /// arrived by then was lost, as when the server's subscription was, so the server reads the
    /// list again.
    const READING_KEPT: Duration = Duration::from_secs(30);

    /// A member list the server is reading for its own subscribers.
    #[derive(Debug)]
    pub(in crate::reverb) struct Reading {
        since: Instant,
        /// The application and the channel the list is of.
        place: (String, String),
        /// The list, once Redis has answered.
        list: oneshot::Receiver<String>,
    }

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

    /// Makes one channel's changes in the order they were queued, and returns the member count,
    /// the channel's cached event when it's a cache channel, and up to `limit` members, when asked
    /// for them. One call makes every change a task has waiting for the channel, and reads the
    /// member list once for all of its new subscribers.
    ///
    /// Each change is five arguments: its kind, the socket, the member's user ID, their ID as
    /// JSON, and their `channel_data`. `j` adds the socket to the member's connections. `l`
    /// removes it, as does a subscriber without a user ID. A socket that leaves without Redis
    /// knowing it was announced by its server alone, so when it names a user that nobody else is
    /// either, that member has left, and the script says so. `h` does only that, and leaves a
    /// socket Redis knows where it is.
    ///
    /// `KEYS`: `roster`, `users`, `conns`, the server's channels, the cached event.
    /// `ARGV`: the scaling channel, the application, the channel, the channel's name among the
    /// server's channels, the keys' lifetime, `limit`, whether the channel caches, whether to
    /// return the members, a key to mark the read with, then the changes.
    ///
    /// With a key, the script publishes a `members_read` message that carries it, in the same
    /// step as it reads the members. Every message of the channel that the servers receive before
    /// that one is older than the members read, and every one after it is newer.
    const CHANGE: &str = r#"
local k = { roster = KEYS[1], users = KEYS[2], conns = KEYS[3] }
local env = { pub = ARGV[1], app = ARGV[2], channel = ARGV[3] }
for at = 10, #ARGV, 5 do
  local socket, user = ARGV[at + 1], ARGV[at + 2]
  if ARGV[at] == 'j' then
    join(k, env, socket, user, ARGV[at + 3], ARGV[at + 4])
  else
    local known = redis.call('HEXISTS', k.conns, socket)
    if ARGV[at] ~= 'h' then leave(k, env, socket) end
    if known == 0 and user ~= '' and redis.call('HEXISTS', k.users, user) == 0 then
      announce(env, 'pusher_internal:member_removed', '{"user_id":' .. ARGV[at + 3] .. '}')
    end
  end
end
if redis.call('EXISTS', KEYS[3]) == 1 then
  redis.call('SADD', KEYS[4], ARGV[4])
  for i = 1, 4 do redis.call('PEXPIRE', KEYS[i], ARGV[5]) end
else
  redis.call('SREM', KEYS[4], ARGV[4])
end
if ARGV[8] ~= '1' then return { 0, false, {} } end
local count = redis.call('HLEN', k.roster)
local limit = tonumber(ARGV[6])
local members
if limit == 0 then
  members = {}
elseif count <= limit then
  members = redis.call('HGETALL', k.roster)
else
  -- One scan may return fewer members than it's asked for, and a member more than once...
  members = {}
  local listed = {}
  local cursor = '0'
  repeat
    local page = redis.call('HSCAN', k.roster, cursor, 'COUNT', limit)
    cursor = page[1]
    for i = 1, #page[2], 2 do
      if #members < limit * 2 and not listed[page[2][i]] then
        listed[page[2][i]] = true
        members[#members + 1] = page[2][i]
        members[#members + 1] = page[2][i + 1]
      end
    end
  until cursor == '0' or #members >= limit * 2
end
local cached = false
if ARGV[7] == '1' then cached = redis.call('GET', KEYS[5]) end
if ARGV[9] ~= '' then
  redis.call('PUBLISH', env.pub, cjson.encode({ type = 'members_read', app_id = env.app, channel = env.channel, key = ARGV[9] }))
end
return { count, cached, members }
"#;

    /// Makes a presence channel's members on this server match the ones the server names: adds
    /// the connections Redis doesn't know, and removes those the server no longer has.
    ///
    /// `KEYS`: `roster`, `users`, `conns`, the server's channels.
    /// `ARGV`: the scaling channel, the application, the channel, the channel's name among the
    /// server's channels, the keys' lifetime, then each member connection's socket, user ID, ID as
    /// JSON, and `channel_data`.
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

    /// Remembers an event as the latest of each cache channel it's for, and publishes it, as one
    /// step. Returns whether Redis remembered it. A Redis server that's out of memory refuses to,
    /// and still publishes: a script may publish then, where a transaction that holds a refused
    /// command isn't run at all.
    ///
    /// `KEYS`: each cache channel's event.
    /// `ARGV`: the scaling channel, the events' lifetime, the event for each key, then the
    /// message to publish.
    const PUBLISH_CACHED: &str = r"
local remembered = 1
for i = 1, #KEYS do
  local reply = redis.pcall('SET', KEYS[i], ARGV[i + 2], 'PX', ARGV[2])
  if type(reply) == 'table' and reply.err then remembered = 0 end
end
redis.call('PUBLISH', ARGV[1], ARGV[#ARGV])
return remembered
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

    /// The scripts that change the member lists, each behind the functions they share. They're
    /// put together once.
    static CHANGE_SCRIPT: LazyLock<String> = LazyLock::new(|| format!("{MEMBERS}{CHANGE}"));
    static SYNC_SCRIPT: LazyLock<String> = LazyLock::new(|| format!("{MEMBERS}{SYNC}"));
    static REAP_SCRIPT: LazyLock<String> = LazyLock::new(|| format!("{MEMBERS}{REAP}"));
    static RETIRE_SCRIPT: LazyLock<String> = LazyLock::new(|| format!("{MEMBERS}{RETIRE}"));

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
        /// When the server started.
        born: std::time::Instant,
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
                born: std::time::Instant::now(),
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

        /// Adds to `pipeline` the command that publishes `message`, which is `envelope` as the
        /// servers read it. An event for cache channels is remembered as the latest of each in the
        /// same step, so the event Redis remembers is the last one the servers received, whichever
        /// servers publish to the channel at once. Returns whether the command remembers an event,
        /// and so replies whether Redis did.
        ///
        /// Only the events an application publishes are remembered for the cluster. A client event
        /// stays in the memory of the servers that deliver it, since any subscriber could
        /// otherwise fill Redis with channels of its own naming.
        pub(in crate::reverb) fn publish_in(
            &self,
            pipeline: &mut Pipeline,
            envelope: &Envelope,
            message: &str,
        ) -> bool {
            let cached = self.cached_by(envelope);
            if cached.is_empty() {
                pipeline.cmd("PUBLISH").arg(&self.channel).arg(message).ignore();
                return false;
            }

            let command = pipeline.cmd("EVAL").arg(PUBLISH_CACHED).arg(cached.len());
            for (key, _) in &cached {
                command.arg(key);
            }
            command.arg(&self.channel).arg(milliseconds(self.timing.cache_ttl));
            for (_, event) in &cached {
                command.arg(event);
            }
            command.arg(message);

            true
        }

        /// The key and the event that remember `envelope`'s event as the latest of each cache
        /// channel it's for.
        fn cached_by(&self, envelope: &Envelope) -> Vec<(String, String)> {
            let Envelope::Message {
                app_id,
                channels,
                payload,
                ..
            } = envelope
            else {
                return Vec::new();
            };
            // Cache channels replay the application's events, not the server's own...
            let internal = payload
                .get("event")
                .and_then(Value::as_str)
                .is_none_or(|event| event.starts_with("pusher_internal:"));
            channels
                .iter()
                .filter(|channel| !internal && Channel::is_cache(channel))
                .map(|channel| {
                    let mut event = payload.clone();
                    event.insert("channel".into(), channel.as_str().into());

                    (self.key("cache", &ident(app_id, channel)), frame::json(&event))
                })
                .collect()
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

        /// Makes `changes` to the presence channel `channel` in the order given. Returns what the
        /// cluster knows of the channel afterwards, when `listed`: its member count, its cached
        /// event, and up to `limit` of its members as [`roster`] reads them.
        async fn change(
            &self,
            app: &str,
            limit: usize,
            channel: &str,
            changes: impl Iterator<Item = &Op>,
            listed: bool,
            mark: Option<&str>,
        ) -> crate::Result<(usize, Option<String>, Vec<String>)> {
            let ident = ident(app, channel);
            let mut script = self
                .connection
                .eval(&CHANGE_SCRIPT)
                .key(self.presence(&ident).as_slice())
                .key(self.key("cache", &ident))
                .arg(&self.channel)
                .arg(app)
                .arg(channel)
                .arg(&ident)
                .arg(milliseconds(self.timing.key_ttl))
                .arg(limit)
                .arg(u8::from(Channel::is_cache(channel)))
                .arg(u8::from(listed))
                .arg(mark.unwrap_or_default());
            for change in changes {
                script = match change {
                    Op::Join {
                        socket,
                        member: Some(member),
                        ..
                    } => script
                        .arg("j")
                        .arg(socket.as_str())
                        .arg(&member.user)
                        .arg(&member.id)
                        .arg(&member.data),
                    Op::Join {
                        socket, member: None, ..
                    } => script.arg("l").arg(socket.as_str()).arg("").arg("").arg(""),
                    Op::Leave {
                        socket, departed, held, ..
                    } => script
                        .arg(if *held { "h" } else { "l" })
                        .arg(socket.as_str())
                        .arg(departed.as_ref().map_or("", |departed| &departed.user))
                        .arg(departed.as_ref().map_or("", |departed| &departed.id))
                        .arg(""),
                    Op::Repair { .. } => script,
                };
            }

            script.await
        }

        /// When the server started on Redis's clock, which times the requests to restart, and that
        /// clock's time now, both in milliseconds since the Unix epoch. The server started at
        /// Redis's time, less how long the server had run when it asked for it. The answer is no earlier than the server really started, and later
        /// by no more than the question took, so a request from before the server started never
        /// passes for a later one. A question that took long, as the first one on a new
        /// connection does, is asked once more.
        async fn started(&self) -> crate::Result<(u64, u64)> {
            let mut started = (0, 0);
            for _ in 0..2 {
                let uptime = self.born.elapsed();
                let (seconds, microseconds) = self.connection.command::<(u64, u64)>("TIME").await?;
                let now = seconds * 1000 + microseconds / 1000;
                started = (
                    now.saturating_sub(u64::try_from(uptime.as_millis()).unwrap_or(u64::MAX)),
                    now,
                );
                if self.born.elapsed().saturating_sub(uptime) <= PROMPT {
                    break;
                }
            }

            Ok(started)
        }

        /// The latest request to restart, which a server that isn't subscribed reads without
        /// pushing its deadline back.
        async fn restart(&self) -> crate::Result<Beat> {
            let restart = self
                .connection
                .command::<Option<String>>("GET")
                .arg(restart_key(&self.channel))
                .await?;

            Ok(Beat {
                lapsed: false,
                elsewhere: Vec::new(),
                stopped: Vec::new(),
                restart: restart.and_then(|restart| serde_json::from_str(&restart).ok()),
            })
        }

        /// Keeps the latest event of each cache channel that has a subscriber on this server for
        /// as long again as Redis keeps an event.
        async fn keep_cached(&self, shared: &Shared) {
            for app in &shared.apps {
                let channels = app.cache_channels();
                for channels in channels.chunks(CACHE_BATCH) {
                    let mut pipeline = ::redis::pipe();
                    for channel in channels {
                        pipeline
                            .cmd("PEXPIRE")
                            .arg(self.key("cache", &ident(&app.settings.id, channel)))
                            .arg(milliseconds(self.timing.cache_ttl))
                            .ignore();
                    }
                    let mut connection = self.connection.clone();
                    let kept = pipeline.query_async::<()>(&mut connection);
                    if !matches!(tokio::time::timeout(PATIENCE, kept).await, Ok(Ok(()))) {
                        return;
                    }
                }
            }
        }

        async fn sync(&self, app: &str, channel: &str, members: &[(SocketId, Member)]) -> crate::Result<()> {
            let ident = ident(app, channel);
            let mut script = self
                .connection
                .eval::<i64>(&SYNC_SCRIPT)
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
                    .eval::<i64>(&RETIRE_SCRIPT)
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
                    .eval(&REAP_SCRIPT)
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

        /// Does what waits for one presence channel: makes its `ops` in Redis in one step while the
        /// server shares, lets the subscribers among them in, and repairs the channel when it
        /// waits for that. A subscriber is let in either way, with what the server itself knows
        /// when Redis can't say.
        ///
        /// Only a connection's last change counts, so a connection that subscribes and
        /// unsubscribes over and over costs Redis one change for each time the task gets to its
        /// channel, however many it queued meanwhile.
        async fn settle(&self, shared: &Shared, state: &State, app: &str, channel: &str, ops: Vec<Op>) {
            let Some(app) = shared.app_by_id(app) else {
                return;
            };
            let mut changes = IndexMap::<SocketId, Op>::new();
            let mut repair = Repair::default();
            for op in ops {
                match &op {
                    Op::Join { socket, .. } | Op::Leave { socket, .. } => {
                        let socket = socket.clone();
                        changes.shift_remove(&socket);
                        changes.insert(socket, op);
                    }
                    Op::Repair { .. } => repair = state.repaired(&app.settings.id, channel),
                }
            }

            if !changes.is_empty() {
                let joins = changes.values().any(|op| matches!(op, Op::Join { .. }));
                let known = self.known(&app, state, channel, changes.values(), joins, None).await;
                for op in changes.into_values() {
                    if let Op::Join { socket, ticket, .. } = op {
                        let welcome = known.as_ref().map(|(roster, cached)| Welcome {
                            roster: Some(roster.clone()),
                            cached: cached.clone(),
                        });
                        app.settle(channel, &socket, ticket, welcome);
                    }
                }
            }
            // A server that's stopping keeps its members in Redis until it leaves the cluster...
            if repair.sync && !state.is_leaving() {
                // The members as they are now, which the changes still waiting leave as they are...
                let members = app.members_of(channel);
                if !state.is_sharing() {
                    state.stale.store(true, Ordering::Relaxed);
                } else if !matches!(
                    tokio::time::timeout(PATIENCE, self.sync(&app.settings.id, channel, &members)).await,
                    Ok(Ok(()))
                ) {
                    state.lost(&app.log);
                }
            }
            // A server with no subscriber on the channel has nobody to send its members...
            if repair.refresh && app.holds_presence(channel) {
                self.read_again(shared, &app, state, channel).await;
            }
        }

        /// Reads the members of `channel` for the server's subscribers, who missed a member who
        /// joined or left.
        ///
        /// The members don't go to the subscribers from here. Messages about the channel's
        /// members from before the read may still wait to be delivered, and would arrive after a
        /// list that already accounts for them: a member who joined and left again would stay in
        /// the subscribers' lists for good. So Redis marks the read among the channel's messages,
        /// and the task that delivers them sends the list when it gets to the mark.
        async fn read_again(&self, shared: &Shared, app: &App, state: &State, channel: &str) {
            if !state.is_sharing() {
                // What the server knows itself is all there is, and no read to put in its place...
                app.resend(channel, None);
                return;
            }
            // A server that isn't subscribed never receives the mark, nor the messages it would put in order...
            if *shared.subscribed.borrow() != Some(true) {
                let known = self.known(app, state, channel, std::iter::empty(), true, None).await;
                app.resend(channel, known.as_ref().map(|(roster, _)| roster.as_str()));
                return;
            }
            let (key, read) = state.reading(&self.node, &app.settings.id, channel);
            match self
                .known(app, state, channel, std::iter::empty(), true, Some(&key))
                .await
            {
                // The task that delivers the mark may have given up on it, and asked for the members again...
                Some((roster, _)) => drop(read.send(roster)),
                None => state.forget_reading(&key),
            }
        }

        /// Makes `changes` to `channel` while the server shares, and returns the channel's member
        /// list and cached event when `listed`. `None` when Redis can't say, which stops the
        /// server sharing when it's because Redis failed.
        async fn known<'a>(
            &self,
            app: &App,
            state: &State,
            channel: &str,
            changes: impl Iterator<Item = &'a Op>,
            listed: bool,
            mark: Option<&str>,
        ) -> Option<(String, Option<String>)> {
            if !state.is_sharing() {
                return None;
            }
            let limit = app.settings.max_listed_members.unwrap_or(MAX_LISTED);
            let changing = self.change(&app.settings.id, limit, channel, changes, listed, mark);
            match tokio::time::timeout(PATIENCE, changing).await {
                Ok(Ok((count, cached, members))) => Some((roster(count, &members), cached)),
                Ok(Err(_)) | Err(_) => {
                    state.lost(&app.log);
                    None
                }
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
        /// until the server stops. Returns the tasks that make the changes, and the ones that
        /// keep the server's place.
        pub(in crate::reverb) fn start(
            self: &Arc<Self>,
            shared: &Arc<Shared>,
            store: Arc<Store>,
            pending: Pending,
        ) -> (Vec<JoinHandle<()>>, Vec<JoinHandle<()>>) {
            shared.log.scaling(|scaling| scaling.sharing(false));
            // The HTTP API reads cached events through the handle every application holds...
            let _ = self.store.set(Arc::clone(&store));
            let workers = pending
                .ops
                .into_iter()
                .zip(pending.repairs)
                .map(|(ops, repairs)| {
                    tokio::spawn(work(
                        Arc::clone(shared),
                        Arc::clone(self),
                        Arc::clone(&store),
                        ops,
                        repairs,
                    ))
                })
                .collect();
            tokio::spawn(look_up(
                Arc::clone(shared),
                Arc::clone(self),
                Arc::clone(&store),
                pending.lookups,
            ));
            let keepers = vec![
                tokio::spawn(beat(Arc::clone(shared), Arc::clone(self), Arc::clone(&store))),
                tokio::spawn(maintain(Arc::clone(shared), Arc::clone(self), store)),
            ];

            (workers, keepers)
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

        /// Expects the member list of `channel` that this server, `node`, is about to read for its
        /// own subscribers. Returns the key that marks the read among the scaling channel's
        /// messages, and where the list goes once it's read.
        pub(in crate::reverb) fn reading(
            &self,
            node: &str,
            app: &str,
            channel: &str,
        ) -> (String, oneshot::Sender<String>) {
            let key = format!("{node}.{}", self.ticket());
            let (read, list) = oneshot::channel();
            let reading = Reading {
                since: Instant::now(),
                place: (app.to_owned(), channel.to_owned()),
                list,
            };
            self.rosters
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(key.clone(), reading);

            (key, read)
        }

        /// Has the member lists read again whose mark never arrived, as when the server lost its
        /// subscription between the read and the mark. Their subscribers would otherwise keep
        /// the list they had.
        pub(in crate::reverb) fn read_lost_again(&self) {
            let mut lost = Vec::new();
            self.rosters
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .retain(|_, reading| {
                    let waiting = reading.since.elapsed() < READING_KEPT;
                    if !waiting {
                        lost.push(reading.place.clone());
                    }

                    waiting
                });
            for (app, channel) in lost {
                self.repair(&app, &channel, Repair::REFRESH);
            }
        }

        /// Whether this server is reading the member list that `key` marks.
        pub(in crate::reverb) fn is_reading(&self, key: &str) -> bool {
            let rosters = self.rosters.lock().unwrap_or_else(PoisonError::into_inner);

            rosters.contains_key(key)
        }

        /// Stops expecting the member list that `key` marks.
        pub(in crate::reverb) fn forget_reading(&self, key: &str) {
            self.rosters.lock().unwrap_or_else(PoisonError::into_inner).remove(key);
        }

        /// The member list that `key` marks, once the server has read it. `None` when the server
        /// isn't reading it, the read failed, or its answer takes longer than the mark waits.
        pub(in crate::reverb) async fn read(&self, key: &str) -> Option<String> {
            let reading = self
                .rosters
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(key)?;

            tokio::time::timeout(MARK_WAITS, reading.list).await.ok()?.ok()
        }

        /// What `channel` waits to have put right, which its task now does.
        pub(in crate::reverb) fn repaired(&self, app: &str, channel: &str) -> Repair {
            let mut repairs = self.repairs.lock().unwrap_or_else(PoisonError::into_inner);

            repairs
                .remove(&(app.to_owned(), channel.to_owned()))
                .unwrap_or_default()
        }

        /// Asks again for each repair whose task had no room to be asked.
        fn ask_again(&self) {
            let mut repairs = self.repairs.lock().unwrap_or_else(PoisonError::into_inner);
            for ((app, channel), repair) in repairs.iter_mut() {
                if !repair.queued {
                    repair.queued = self.ask(app, channel);
                }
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

    /// Makes the changes `ops` in Redis, and the `repairs` between them, until the server stops,
    /// and then the changes that still wait. The server's connections have closed by then, so no
    /// more changes follow.
    ///
    /// The changes come first. A few repairs go along with each round of them, so a task that's
    /// busy with members who join and leave still repairs its channels, and repairs never take
    /// those members' room.
    async fn work(
        shared: Arc<Shared>,
        state: Arc<State>,
        store: Arc<Store>,
        mut ops: mpsc::Receiver<Op>,
        mut repairs: mpsc::Receiver<Op>,
    ) {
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
                    repair = repairs.recv() => match repair {
                        Some(repair) => batch.push(repair),
                        None => return,
                    },
                }
                for _ in 0..REPAIRS {
                    match repairs.try_recv() {
                        Ok(repair) => batch.push(repair),
                        Err(_) => break,
                    }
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
            futures_util::future::join_all(channels.into_iter().map(|((app, channel), ops)| async move {
                store.settle(shared, state, &app, &channel, ops).await;
            }))
            .await;
        }
    }

    /// Answers the subscribers of cache channels that wait for their channel's latest event,
    /// until the server stops. The subscribers that wait at the same time are answered from one
    /// read, which reads each channel's event once.
    async fn look_up(shared: Arc<Shared>, state: Arc<State>, store: Arc<Store>, mut lookups: mpsc::Receiver<Lookup>) {
        let mut shutdown = shared.shutdown.subscribe();
        let mut batch = Vec::with_capacity(CACHE_BATCH);

        loop {
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|stopped| *stopped) => return,
                received = lookups.recv_many(&mut batch, CACHE_BATCH) => if received == 0 {
                    return;
                },
            }

            let mut keys = IndexMap::<String, Option<String>>::new();
            for lookup in &batch {
                keys.entry(store.key("cache", &ident(&lookup.app, &lookup.channel)))
                    .or_default();
            }
            let cached = if state.is_sharing() {
                let reading = store
                    .connection
                    .command::<Vec<Option<String>>>("MGET")
                    .arg(keys.keys().collect::<Vec<_>>());
                match tokio::time::timeout(PATIENCE, reading).await {
                    Ok(Ok(events)) => {
                        for (cached, event) in keys.values_mut().zip(events) {
                            *cached = event;
                        }
                        true
                    }
                    Ok(Err(_)) | Err(_) => {
                        state.lost(&shared.log);
                        false
                    }
                }
            } else {
                false
            };
            for lookup in batch.drain(..) {
                let Some(app) = shared.app_by_id(&lookup.app) else {
                    continue;
                };
                let welcome = cached.then(|| Welcome {
                    roster: None,
                    cached: keys
                        .get(&store.key("cache", &ident(&lookup.app, &lookup.channel)))
                        .cloned()
                        .flatten(),
                });
                app.settle(&lookup.channel, &lookup.socket, lookup.ticket, welcome);
            }
        }
    }

    /// Keeps the server's place in the cluster until the server stops: pushes its deadline back,
    /// shares its connection count, and reads the other servers'. Nothing else runs on this task,
    /// so nothing the server has to repair or clean up delays its heartbeat, which would have the
    /// other servers take it for stopped.
    ///
    /// A server that isn't subscribed wouldn't hear who joins and leaves, and its own changes
    /// only reach Redis once it sends its channels again. It doesn't push its deadline back
    /// meanwhile, so the others stop counting on it once the deadline passes, as they do for a
    /// server that stopped.
    ///
    /// The task also asks the server to restart when Redis has a request to that the server
    /// hasn't [acted on](Restarts), for the requests that didn't reach the server over the
    /// scaling channel.
    async fn beat(shared: Arc<Shared>, state: Arc<State>, store: Arc<Store>) {
        let mut shutdown = shared.shutdown.subscribe();
        let mut subscription = shared.subscribed.subscribe();
        // Whether the outage that's going on has logged why the server can't reach Redis...
        let mut explained = false;
        let mut restarts = Restarts::default();

        loop {
            let subscribed = *subscription.borrow_and_update() == Some(true);
            // A server that isn't subscribed wouldn't hear who joins and leaves, so it stops sharing at once...
            if !subscribed {
                state.lost(&shared.log);
            }
            let reaching = async {
                if subscribed {
                    store.heartbeat(&shared).await
                } else {
                    store.restart().await
                }
            };
            // A server that stops doesn't wait for a heartbeat that Redis is slow to answer...
            let beat = tokio::select! {
                biased;
                _ = shutdown.wait_for(|stopped| *stopped) => return,
                beat = tokio::time::timeout(PATIENCE, reaching) => beat,
            };
            let beat = match beat {
                Ok(beat) => beat,
                Err(_) => Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into()),
            };
            if let Ok(beat) = &beat {
                // Only the first request the server reads is told from an earlier one by when the server started...
                let times = match restarts.is_first() {
                    true => tokio::time::timeout(PATIENCE, store.started())
                        .await
                        .ok()
                        .and_then(Result::ok),
                    false => Some((0, u64::MAX)),
                };
                if let Some((started, now)) = times
                    && let Some(restart) = restarts.read(beat.restart, started, now)
                {
                    shared.restart(restart);
                }
            }
            match beat {
                Ok(beat) if subscribed => {
                    state.registered.store(true, Ordering::Relaxed);
                    explained = false;
                    let mut total = 0;
                    for (app, elsewhere) in shared.apps.iter().zip(beat.elsewhere) {
                        app.set_elsewhere(elsewhere);
                        total += elsewhere;
                    }
                    shared.log.scaling(|scaling| scaling.elsewhere(total));
                    if !state.sharing.swap(true, Ordering::Relaxed) {
                        state.stretch.fetch_add(1, Ordering::Relaxed);
                        state.stale.store(true, Ordering::Relaxed);
                        shared.log.scaling(|scaling| scaling.sharing(true));
                        tracing::info!(
                            target: TARGET,
                            "Reverb is sharing its presence members, cache channels, and connection count with the cluster"
                        );
                    }
                    // Another server may have removed this one's members...
                    if beat.lapsed {
                        state.stale.store(true, Ordering::Relaxed);
                    }
                    *state.stopped.lock().unwrap_or_else(PoisonError::into_inner) = beat.stopped;
                    state.beat.notify_one();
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

    /// After each heartbeat, and until the server stops: sends Redis the server's channels again
    /// when it may have missed changes to any of them, asks again for the repairs that waited for
    /// room, and cleans up after the servers that stopped.
    ///
    /// Each round has a set time, well within the time the server has before its own deadline
    /// passes, and leaves what it didn't get to for the next round.
    async fn maintain(shared: Arc<Shared>, state: Arc<State>, store: Arc<Store>) {
        let mut shutdown = shared.shutdown.subscribe();
        let budget = (store.timing.node_ttl.saturating_sub(store.timing.heartbeat) / 2).max(store.timing.heartbeat);
        let mut times = Times {
            synced: Instant::now(),
            stretch: 0,
            sharing_since: Instant::now(),
        };

        loop {
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|stopped| *stopped) => return,
                () = state.beat.notified() => {}
            }
            if !state.is_sharing() {
                continue;
            }
            // A server that stops leaves the rest of the round, which the other servers finish...
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|stopped| *stopped) => return,
                () = round(&shared, &state, &store, budget, &mut times) => {}
            }
        }
    }

    /// When a server last sent its channels again, and since when it has shared without a break.
    struct Times {
        synced: Instant,
        /// Which stretch of sharing `sharing_since` is the start of.
        stretch: u64,
        sharing_since: Instant,
    }

    /// One round of what [`maintain`] does, within `budget`.
    async fn round(shared: &Shared, state: &State, store: &Store, budget: Duration, times: &mut Times) {
        let round = Instant::now() + budget;
        // After an outage every server's deadline has passed, and each gets its grace to push its own back...
        let current = state.stretch.load(Ordering::Relaxed);
        if current != times.stretch {
            times.stretch = current;
            times.sharing_since = Instant::now();
        }

        if state.stale.swap(false, Ordering::Relaxed) || times.synced.elapsed() >= store.timing.resync {
            match tokio::time::timeout_at(round, resync(shared, state, store)).await {
                Ok(true) => times.synced = Instant::now(),
                Ok(false) | Err(_) => state.stale.store(true, Ordering::Relaxed),
            }
        }
        state.read_lost_again();
        state.ask_again();
        if times.sharing_since.elapsed() >= store.timing.grace {
            let stopped = std::mem::take(&mut *state.stopped.lock().unwrap_or_else(PoisonError::into_inner));
            for node in stopped.iter().filter(|node| **node != store.node) {
                match tokio::time::timeout_at(round, store.reap(node)).await {
                    Ok(Ok(true)) => {
                        shared.log.scaling(|scaling| scaling.reaped());
                        tracing::info!(
                            target: TARGET,
                            "Reverb removed the presence members of a server that stopped"
                        );
                    }
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
        }
    }

    /// Notes every presence channel that this server has members on, or that Redis says it has,
    /// for its members to be sent again, and keeps the events of the server's cache channels.
    /// Returns whether it found them all.
    async fn resync(shared: &Shared, state: &State, store: &Store) -> bool {
        let known = tokio::time::timeout(
            PATIENCE,
            store
                .connection
                .command::<Vec<String>>("SMEMBERS")
                .arg(store.channels(&store.node)),
        );
        let Ok(Ok(known)) = known.await else {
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
            state.repair(&app, &channel, Repair::SYNC);
        }
        store.keep_cached(shared).await;

        true
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn leave(channel: &str, socket: &str) -> Op {
            Op::Leave {
                app: "app".to_owned(),
                channel: channel.to_owned(),
                socket: SocketId::from(socket),
                departed: None,
                held: false,
            }
        }

        #[tokio::test(start_paused = true)]
        async fn members_whose_mark_never_arrives_are_read_again() {
            let (state, _pending) = State::new();
            let (lost, _read) = state.reading("1", "app", "presence-room");
            tokio::time::sleep(READING_KEPT - Duration::from_secs(1)).await;
            let (recent, _read) = state.reading("1", "app", "presence-lobby");

            // The server still expects both marks...
            state.read_lost_again();
            assert!(state.is_reading(&lost) && state.is_reading(&recent));
            assert_eq!(state.waiting_repair("app", "presence-room"), None);

            // One of them is overdue, as when the server lost its subscription before the mark arrived, so its
            // subscribers would keep the list they had...
            tokio::time::sleep(Duration::from_secs(1)).await;
            state.read_lost_again();
            assert!(!state.is_reading(&lost) && state.is_reading(&recent));
            assert!(
                state
                    .waiting_repair("app", "presence-room")
                    .is_some_and(|repair| repair.refresh && !repair.sync)
            );
            assert_eq!(state.waiting_repair("app", "presence-lobby"), None);
        }

        #[test]
        fn a_change_the_server_has_no_room_for_costs_its_own_channel_a_repair_and_no_other() {
            let (state, mut pending) = State::new();
            let busy = state.task_of(("app", "presence-busy"));
            let repairs = |pending: &mut Pending| {
                let mut asked = Vec::new();
                for queue in &mut pending.repairs {
                    while let Ok(Op::Repair { channel, .. }) = queue.try_recv() {
                        asked.push(channel);
                    }
                }
                asked
            };

            // One channel's task falls behind, and has no room for more of its members...
            for _ in 0..super::super::QUEUE_CAPACITY {
                assert!(state.queue(leave("presence-busy", "1.1")));
            }
            for _ in 0..50 {
                assert!(!state.queue(leave("presence-busy", "1.2")));
            }
            // The channel is repaired once, however many changes it missed, and the server isn't taken to have
            // missed changes to every channel...
            assert_eq!(
                state.waiting_repair("app", "presence-busy"),
                Some(Repair {
                    queued: true,
                    ..Repair::SYNC
                })
            );
            assert_eq!(repairs(&mut pending), ["presence-busy"]);
            assert!(!state.stale.load(Ordering::Relaxed));
            assert_eq!(state.repairs.lock().unwrap().len(), 1);

            // The repair waits apart from the changes, so it takes no room from another channel's members, and
            // a channel on the same task still has none until the task catches up...
            let quiet = (0..)
                .map(|room| format!("presence-quiet-{room}"))
                .find(|channel| state.task_of(("app", channel)) != busy || state.queues.len() == 1)
                .unwrap();
            if state.queues.len() > 1 {
                assert!(state.queue(leave(&quiet, "1.3")));
                assert_eq!(state.waiting_repair("app", &quiet), None);
            }
            assert_eq!(pending.ops[busy].len(), super::super::QUEUE_CAPACITY);

            // The task that repairs takes the channel off the list, so a later miss asks again...
            assert!(state.repaired("app", "presence-busy").sync);
            assert!(!state.queue(leave("presence-busy", "1.2")));
            assert_eq!(repairs(&mut pending), ["presence-busy"]);

            // A task with no room to be asked is asked again after the next heartbeat...
            for room in 0..super::super::REPAIR_CAPACITY * state.repairing.len() + 1 {
                state.repair("app", &format!("presence-{room}"), Repair::SYNC);
            }
            let unasked = || {
                state
                    .repairs
                    .lock()
                    .unwrap()
                    .values()
                    .filter(|repair| !repair.queued)
                    .count()
            };
            assert!(unasked() > 0);
            let asked = repairs(&mut pending).len();
            state.ask_again();
            assert_eq!(unasked(), 0);
            assert!(asked + repairs(&mut pending).len() > super::super::REPAIR_CAPACITY * state.repairing.len());
        }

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
