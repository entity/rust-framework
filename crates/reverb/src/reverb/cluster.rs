//! What the HTTP API reports about a whole cluster: its connections, its channels, and their
//! users.
//!
//! A server that [scales](super::scaling) asks every server of its cluster a [`Question`], and
//! each one publishes its [`Answer`] on the scaling channel. The server that asked merges the
//! answers with its own: connections and subscriptions add up, and a presence member who is
//! connected to several servers is one user.
//!
//! Redis tells the server how many subscribers received its question, and the server waits for
//! that many answers. An [`Inquiry`] is open before the question is published, so the answers
//! count whether they arrive before or after Redis reports the subscribers. A subscriber that
//! doesn't answer in time, such as a server that's stopping, or one from a release that doesn't
//! know the question, leaves the answer partial: the API then reports what the others answered.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::Notify;

use super::app::UsersError;
use super::channel::{Channel, Details, Info, Kind, vacant_info};

/// How many questions a server may have open at once. Past that, the API reports what the server
/// itself knows.
const MAX_OPEN: usize = 1024;

/// What a server asks the others about an application, as the `payload` of a `metrics` message,
/// such as `{"type":"channels","filter":"presence-","info":["user_count"]}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum Question {
    /// How many connections are subscribed to at least one channel.
    Connections,
    /// The channels with subscribers whose names start with `filter`.
    Channels { filter: String, info: Info },
    /// The channels called `names`.
    Channel { names: Vec<String>, info: Info },
    /// A question from a later release, which this server can't answer.
    #[serde(other)]
    Unsupported,
}

/// What one server knows of what a [`Question`] asks, or what the cluster's servers know together.
#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
pub(super) struct Answer {
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(super) connections: usize,
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pub(super) channels: IndexMap<String, Details>,
}

impl Question {
    /// Whether the question asks for the latest event of cache channels.
    #[cfg(feature = "redis")]
    pub(super) fn wants_cache(&self) -> bool {
        match self {
            Self::Channels { info, .. } | Self::Channel { info, .. } => info.wants("cache"),
            Self::Connections | Self::Unsupported => false,
        }
    }
}

fn is_zero(count: &usize) -> bool {
    *count == 0
}

impl Answer {
    /// Adds another server's answer. A connection is open on one server only, so the servers'
    /// connections add up.
    #[cfg_attr(
        not(any(feature = "redis", test)),
        expect(dead_code, reason = "only a server with a Redis connection hears the others")
    )]
    fn merge(&mut self, other: Self) {
        self.connections = self.connections.saturating_add(other.connections);
        for (name, details) in other.channels {
            match self.channels.entry(name) {
                indexmap::map::Entry::Occupied(mut known) => known.get_mut().merge(details),
                indexmap::map::Entry::Vacant(unknown) => {
                    unknown.insert(details);
                }
            }
        }
    }

    /// The details `info` asks for of every channel, by name.
    pub(super) fn channels(&self, info: &Info) -> Map<String, Value> {
        let mut channels: Map<String, Value> = self
            .channels
            .iter()
            .map(|(name, details)| (name.clone(), Value::Object(details.info(name, info))))
            .collect();
        channels.sort_keys();

        channels
    }

    /// The details `info` asks for of the channel `name`, which has no subscribers when no server
    /// knows it.
    pub(super) fn channel(&self, name: &str, info: &Info) -> Value {
        Value::Object(match self.channels.get(name) {
            Some(details) => details.info(name, info),
            None => vacant_info(info),
        })
    }

    /// The user IDs subscribed to the presence channel `name`.
    pub(super) fn users(&self, name: &str) -> Result<&[Value], UsersError> {
        let details = self.channels.get(name).ok_or(UsersError::NotFound)?;
        match Channel::kind_of(name) {
            Kind::Presence => Ok(details.user_ids()),
            Kind::Public | Kind::Private => Err(UsersError::NotPresence),
        }
    }
}

/// How many answers a server waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expected {
    /// Redis hasn't said yet how many subscribers received the question.
    Unknown,
    /// As many as the subscribers that received the question.
    Answers(usize),
    /// None, since the question couldn't be published.
    Unasked,
}

/// A question that waits for its answers.
#[derive(Debug)]
struct Open {
    /// The answers so far, merged, starting with the server's own.
    answer: Answer,
    answered: usize,
    expected: Expected,
    /// Wakes the request that asked, once every answer is in or none will come.
    settled: Arc<Notify>,
}

impl Open {
    fn is_complete(&self) -> bool {
        matches!(self.expected, Expected::Answers(expected) if self.answered >= expected)
    }

    fn wake_if_settled(&self) {
        if self.is_complete() || self.expected == Expected::Unasked {
            self.settled.notify_one();
        }
    }
}

/// The questions a server has asked its cluster and is still waiting on, by their keys.
#[derive(Debug)]
pub(super) struct Inquiries {
    /// A random number that starts every key, so no two servers ask with the same key.
    server: u64,
    next: AtomicU64,
    open: Mutex<HashMap<String, Open>>,
}

impl Inquiries {
    pub(super) fn new() -> Self {
        Self {
            server: getrandom::u64().expect("the operating system provides random numbers"),
            next: AtomicU64::new(1),
            open: Mutex::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Open>> {
        self.open.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Opens a question that starts from the server's `own` answer, before the question is
    /// published. Gives `own` back when too many questions are open already.
    #[must_use = "an inquiry stays open until it's resolved or dropped"]
    pub(super) fn open(self: &Arc<Self>, own: Answer) -> Result<Inquiry, Answer> {
        let mut open = self.lock();
        if open.len() >= MAX_OPEN {
            return Err(own);
        }
        let key = format!("{:x}.{:x}", self.server, self.next.fetch_add(1, Ordering::Relaxed));
        let settled = Arc::new(Notify::new());
        open.insert(
            key.clone(),
            Open {
                answer: own,
                answered: 0,
                expected: Expected::Unknown,
                settled: Arc::clone(&settled),
            },
        );

        Ok(Inquiry {
            inquiries: Arc::clone(self),
            key,
            settled,
        })
    }

    /// Counts a subscriber's answer to the question `key`, and merges what it knows. The server
    /// counts its own copy of the question as an answer that carries nothing, since its own
    /// answer is what the question started from. Returns whether this server is waiting on `key`.
    #[cfg_attr(
        not(any(feature = "redis", test)),
        expect(dead_code, reason = "only a server with a Redis connection hears the others")
    )]
    pub(super) fn answered(&self, key: &str, answer: Option<Answer>) -> bool {
        let mut open = self.lock();
        let Some(open) = open.get_mut(key) else {
            return false;
        };
        open.answered += 1;
        if let Some(answer) = answer {
            open.answer.merge(answer);
        }
        open.wake_if_settled();

        true
    }

    /// Whether this server is waiting on the question `key`.
    #[cfg_attr(
        not(any(feature = "redis", test)),
        expect(dead_code, reason = "only a server with a Redis connection hears the others")
    )]
    pub(super) fn is_open(&self, key: &str) -> bool {
        self.lock().contains_key(key)
    }

    /// Records how many answers the question `key` waits for, or `None` when it couldn't be
    /// published.
    pub(super) fn published(&self, key: &str, receivers: Option<usize>) {
        if let Some(open) = self.lock().get_mut(key) {
            open.expected = receivers.map_or(Expected::Unasked, Expected::Answers);
            open.wake_if_settled();
        }
    }
}

/// A question the server is waiting on. Dropping it stops the wait, and later answers are ignored.
#[derive(Debug)]
pub(super) struct Inquiry {
    inquiries: Arc<Inquiries>,
    key: String,
    settled: Arc<Notify>,
}

/// The merged answer to a question, and whether every subscriber that received it answered.
#[derive(Debug, PartialEq)]
pub(super) struct Resolved {
    pub(super) answer: Answer,
    pub(super) answered: usize,
    /// How many subscribers received the question. `None` when it wasn't published, or when
    /// Redis hadn't said in time.
    pub(super) expected: Option<usize>,
}

impl Resolved {
    /// An answer that holds only what this server knows, since it couldn't ask the others.
    pub(super) fn unasked(own: Answer) -> Self {
        Self {
            answer: own,
            answered: 0,
            expected: None,
        }
    }

    pub(super) fn is_complete(&self) -> bool {
        self.expected.is_some_and(|expected| self.answered >= expected)
    }
}

impl Inquiry {
    pub(super) fn key(&self) -> &str {
        &self.key
    }

    /// Waits until every subscriber has answered, for at most `timeout`, and returns what has
    /// arrived by then.
    pub(super) async fn resolve(self, timeout: Duration) -> Resolved {
        let _ = tokio::time::timeout(timeout, self.settled.notified()).await;
        let open = self.inquiries.lock().remove(&self.key);

        match open {
            Some(open) => Resolved {
                answer: open.answer,
                answered: open.answered,
                expected: match open.expected {
                    Expected::Answers(expected) => Some(expected),
                    Expected::Unknown | Expected::Unasked => None,
                },
            },
            None => Resolved::unasked(Answer::default()),
        }
    }
}

impl Drop for Inquiry {
    fn drop(&mut self) {
        self.inquiries.lock().remove(&self.key);
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const WAIT: Duration = Duration::from_secs(2);

    fn answer(value: Value) -> Answer {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn questions_and_answers_are_plain_json() {
        let info = Info::parse("user_count,cache");
        for (question, json) in [
            (Question::Connections, json!({ "type": "connections" })),
            (
                Question::Channels {
                    filter: "presence-".into(),
                    info: info.clone(),
                },
                json!({ "type": "channels", "filter": "presence-", "info": ["user_count", "cache"] }),
            ),
            (
                Question::Channel {
                    names: vec!["orders".into()],
                    info,
                },
                json!({ "type": "channel", "names": ["orders"], "info": ["user_count", "cache"] }),
            ),
        ] {
            assert_eq!(serde_json::to_value(&question).unwrap(), json);
            assert_eq!(serde_json::from_value::<Question>(json).unwrap(), question);
        }
        for later in [
            json!({ "type": "servers" }),
            json!({ "type": "servers", "region": "eu" }),
        ] {
            assert_eq!(
                serde_json::from_value::<Question>(later).unwrap(),
                Question::Unsupported
            );
        }

        let own = answer(json!({
            "connections": 2,
            "channels": { "presence-room": { "subscriptions": 2, "users": [1, "2"] } },
        }));
        assert_eq!(
            serde_json::to_string(&own).unwrap(),
            r#"{"connections":2,"channels":{"presence-room":{"subscriptions":2,"users":[1,"2"]}}}"#
        );
        assert_eq!(serde_json::to_string(&Answer::default()).unwrap(), "{}");
    }

    #[test]
    fn merges_a_user_of_two_servers_into_one_and_adds_up_the_rest() {
        let mut merged = answer(json!({
            "connections": 2,
            "channels": {
                "presence-room": { "subscriptions": 2, "users": [1, 2] },
                "orders": { "subscriptions": 1 },
            },
        }));
        merged.merge(answer(json!({
            "connections": 3,
            "channels": {
                "presence-room": { "subscriptions": 3, "users": ["2", 3, 1] },
                "cache-prices": { "subscriptions": 1, "cache": { "event": "Priced" } },
            },
        })));

        assert_eq!(merged.connections, 5);
        let info = Info::parse("occupied,user_count,subscription_count,cache");
        assert_eq!(
            Value::Object(merged.channels(&info)),
            json!({
                "cache-prices": { "occupied": true, "subscription_count": 1, "cache": { "event": "Priced" } },
                "orders": { "occupied": true, "subscription_count": 1 },
                "presence-room": { "occupied": true, "user_count": 3 },
            })
        );
        assert_eq!(merged.users("presence-room").unwrap(), [json!(1), json!(2), json!(3)]);
        assert_eq!(merged.users("orders"), Err(UsersError::NotPresence));
        assert_eq!(merged.users("presence-empty"), Err(UsersError::NotFound));
        assert_eq!(merged.channel("nowhere", &info), json!({ "occupied": false }));
    }

    #[tokio::test(start_paused = true)]
    async fn resolves_at_once_when_the_answers_arrive_before_the_subscriber_count() {
        let inquiries = Arc::new(Inquiries::new());
        let inquiry = inquiries.open(answer(json!({ "connections": 1 }))).unwrap();
        let key = inquiry.key().to_owned();

        // Both servers answer, and this server's own question comes back, before Redis reports the subscribers...
        assert!(inquiries.answered(&key, Some(answer(json!({ "connections": 2 })))));
        assert!(inquiries.answered(&key, None));
        assert!(inquiries.answered(&key, Some(answer(json!({ "connections": 4 })))));
        inquiries.published(&key, Some(3));

        let started = tokio::time::Instant::now();
        let resolved = inquiry.resolve(WAIT).await;
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert!(resolved.is_complete());
        assert_eq!(resolved.answer.connections, 7);
        assert!(inquiries.lock().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn resolves_as_soon_as_the_last_answer_arrives() {
        let inquiries = Arc::new(Inquiries::new());
        let inquiry = inquiries.open(Answer::default()).unwrap();
        let key = inquiry.key().to_owned();
        inquiries.published(&key, Some(2));
        inquiries.answered(&key, None);

        let answering = Arc::clone(&inquiries);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            answering.answered(&key, Some(answer(json!({ "connections": 5 }))));
        });
        let started = tokio::time::Instant::now();
        let resolved = inquiry.resolve(WAIT).await;

        assert_eq!(started.elapsed(), Duration::from_millis(300));
        assert!(resolved.is_complete());
        assert_eq!(resolved.answer.connections, 5);
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_that_never_answers_leaves_a_partial_answer_after_the_timeout() {
        let inquiries = Arc::new(Inquiries::new());
        let inquiry = inquiries.open(answer(json!({ "connections": 1 }))).unwrap();
        let key = inquiry.key().to_owned();
        inquiries.published(&key, Some(3));
        inquiries.answered(&key, None);
        inquiries.answered(&key, Some(answer(json!({ "connections": 2 }))));

        let started = tokio::time::Instant::now();
        let resolved = inquiry.resolve(WAIT).await;

        assert_eq!(started.elapsed(), WAIT);
        assert!(!resolved.is_complete());
        assert_eq!((resolved.answered, resolved.expected), (2, Some(3)));
        assert_eq!(resolved.answer.connections, 3);
        // An answer that arrives too late is ignored...
        assert!(!inquiries.answered(&key, Some(Answer::default())));
    }

    #[tokio::test(start_paused = true)]
    async fn a_question_that_cant_be_published_resolves_at_once_with_the_servers_own_answer() {
        let inquiries = Arc::new(Inquiries::new());
        let inquiry = inquiries.open(answer(json!({ "connections": 1 }))).unwrap();
        inquiries.published(inquiry.key(), None);

        let started = tokio::time::Instant::now();
        let resolved = inquiry.resolve(WAIT).await;

        assert_eq!(started.elapsed(), Duration::ZERO);
        assert!(!resolved.is_complete());
        assert_eq!(resolved.answer.connections, 1);
    }

    #[test]
    fn keeps_a_bounded_number_of_questions_open_and_forgets_the_dropped_ones() {
        let inquiries = Arc::new(Inquiries::new());
        let open: Vec<Inquiry> = (0..MAX_OPEN)
            .map(|_| inquiries.open(Answer::default()).unwrap())
            .collect();

        let refused = inquiries.open(answer(json!({ "connections": 1 }))).unwrap_err();
        assert_eq!(refused.connections, 1);

        drop(open);
        assert!(inquiries.lock().is_empty());
        assert!(inquiries.open(Answer::default()).is_ok());
    }
}
