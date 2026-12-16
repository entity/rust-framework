//! How a server that stops hands its connections over to the servers that keep running.
//!
//! A server that's told to stop, or to restart, has a window to do so in. It stops accepting
//! connections and requests at once. Over the first part of the window it tells its connections to
//! connect again, one after another at an even pace, so the servers that take them over never
//! receive them all at the same moment. Each connection receives a `pusher:error` with code 4200,
//! on which Pusher clients reconnect right away, after the messages already queued for it.
//!
//! The rest of the window is for the connections that are slow to close, and for a server that
//! [scales](super::scaling) to publish what it still has queued and take itself out of its
//! cluster. Such a server first gives the browsers a moment to reach another server, so the
//! presence members among them don't leave their channels in between.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::time::Instant;

/// At most how long a draining server waits between two connections it tells to connect again. A
/// server with few connections is therefore done long before its window ends.
const PACE: Duration = Duration::from_millis(10);

/// At most how much of the window the server keeps for what follows the last connection's turn.
const TAIL: Duration = Duration::from_secs(5);

/// How long a server that scales gives the browsers it told to connect again to reach another
/// server, before it removes their presence members. A member who is back by then never leaves.
pub(super) const RECONNECT: Duration = Duration::from_secs(1);

/// When each connection of a server that stops closes, and when the server gives up waiting.
#[derive(Clone, Debug)]
pub(super) struct Drain {
    started: Instant,
    window: Duration,
    /// How long after the connection before it each connection is told to connect again.
    interval: Duration,
    /// How many connections were open when the server began to stop.
    connections: usize,
    /// How many connections have taken their turn.
    turns: Arc<AtomicUsize>,
}

impl Drain {
    /// A drain of `connections` that starts now and ends within `window`.
    pub(super) fn new(window: Duration, connections: usize) -> Self {
        let interval = match u32::try_from(connections) {
            Ok(0) => Duration::ZERO,
            Ok(connections) => (Self::spread(window) / connections).min(PACE),
            Err(_) => Duration::ZERO,
        };

        Self {
            started: Instant::now(),
            window,
            interval,
            connections,
            turns: Arc::default(),
        }
    }

    /// How much of `window` the connections' turns are spread over.
    fn spread(window: Duration) -> Duration {
        window - (window / 2).min(TAIL)
    }

    /// When the next connection to ask is told to connect again. Each connection asks once. A
    /// connection that opened after the server began to stop goes with the last one.
    pub(super) fn turn(&self) -> Instant {
        let turn = self
            .turns
            .fetch_add(1, Ordering::Relaxed)
            .min(self.connections.saturating_sub(1));

        self.started + self.interval.saturating_mul(u32::try_from(turn).unwrap_or(u32::MAX))
    }

    /// How many connections were open when the server began to stop.
    pub(super) fn connections(&self) -> usize {
        self.connections
    }

    /// When the server stops waiting for its connections to close. A server that has more to do
    /// afterwards keeps the second half of what follows the last connection's turn for it.
    pub(super) fn closed_by(&self, more_to_do: bool) -> Instant {
        let spread = Self::spread(self.window);
        let tail = self.window - spread;

        self.started + if more_to_do { spread + tail / 2 } else { self.window }
    }

    /// When the server stops, whatever is left to do.
    pub(super) fn deadline(&self) -> Instant {
        self.started + self.window
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn turns(drain: &Drain, connections: usize) -> Vec<Duration> {
        (0..connections).map(|_| drain.turn() - drain.started).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn spreads_the_connections_evenly_over_the_first_part_of_the_window() {
        // Half of a short window is for the turns, and the rest for what follows them...
        let drain = Drain::new(Duration::from_secs(4), 1000);
        let turns = turns(&drain, 1000);
        assert_eq!(turns[0], Duration::ZERO);
        assert_eq!(turns[1], Duration::from_millis(2));
        assert_eq!(turns[500], Duration::from_secs(1));
        assert_eq!(turns[999], Duration::from_millis(1998));
        assert!(
            turns
                .windows(2)
                .all(|pair| pair[1] - pair[0] == Duration::from_millis(2))
        );
        assert_eq!(drain.closed_by(true) - drain.started, Duration::from_secs(3));
        assert_eq!(drain.closed_by(false) - drain.started, Duration::from_secs(4));
        assert_eq!(drain.deadline() - drain.started, Duration::from_secs(4));

        // A long window keeps five seconds for what follows...
        let drain = Drain::new(Duration::from_secs(30), 100_000);
        let turns = self::turns(&drain, 100_000);
        assert_eq!(turns[99_999], Duration::from_micros(24_999_750));
        assert_eq!(drain.closed_by(true) - drain.started, Duration::from_millis(27_500));
    }

    #[tokio::test(start_paused = true)]
    async fn a_server_with_few_connections_doesnt_take_its_whole_window() {
        let drain = Drain::new(Duration::from_secs(30), 3);

        assert_eq!(
            turns(&drain, 3),
            [Duration::ZERO, Duration::from_millis(10), Duration::from_millis(20)]
        );
        // A connection that opened since goes with the last one...
        assert_eq!(drain.turn() - drain.started, Duration::from_millis(20));
    }

    #[tokio::test(start_paused = true)]
    async fn a_window_of_no_time_closes_every_connection_at_once() {
        let drain = Drain::new(Duration::ZERO, 50);
        assert!(turns(&drain, 50).iter().all(Duration::is_zero));
        assert_eq!(drain.deadline(), drain.started);

        let empty = Drain::new(Duration::from_secs(4), 0);
        assert_eq!(empty.turn(), empty.started);
    }
}
