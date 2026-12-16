# WebSockets

- [Introduction](#introduction)
    - [The Pusher protocol](#the-pusher-protocol)
- [Installation](#installation)
- [Configuration](#configuration)
    - [Application credentials](#application-credentials)
    - [Server address](#server-address)
    - [TLS](#tls)
    - [Allowed origins](#allowed-origins)
    - [Connection timeouts and limits](#connection-timeouts-and-limits)
    - [Client events](#client-events)
    - [Rate limiting](#rate-limiting)
    - [Metrics address](#metrics-address)
    - [Scaling](#scaling)
    - [Serving multiple applications](#serving-multiple-applications)
- [Running the server](#running-the-server)
    - [Debugging](#debugging)
- [Monitoring](#monitoring)
    - [Logs](#logs)
    - [Metrics](#metrics)
- [Production](#production)

<a name="introduction"></a>
## Introduction

Laravel ships with Reverb, a local WebSocket server so you can develop realtime features with [broadcasting](broadcasting.md) and Laravel Echo on your machine without running an external service.

For example, while building an order tracking page, you can start Reverb alongside your application, dispatch an `OrderShipped` event from a handler, and watch the update arrive in your browser over a local WebSocket connection.

This server is for local development. When you deploy to production, switch your credentials to managed Reverb on [Laravel Cloud](https://laravel.com/cloud). To learn how to broadcast events, authorize private and presence channels, and subscribe from the browser with Echo, check out the [broadcasting guide](broadcasting.md).

<a name="the-pusher-protocol"></a>
### The Pusher protocol

Reverb implements the Pusher protocol rather than a raw WebSocket wire format. Because of that, you don't need to build message framing, reconnection handling, or channel routing yourself. Laravel Echo, `pusher-js`, and any other Pusher-compatible client library can connect to Reverb without custom adapters, and you can move from local `reverb:start` to managed Reverb on [Laravel Cloud](https://laravel.com/cloud) by updating only your environment variables.

Rather than passing messages directly between individual sockets, the protocol organizes connections around named channels and client events:

- **Public channels** let any connected client subscribe without authorization and receive broadcast events, such as deployment notices or live scores.
- **Private channels** (`private-*`) restrict user-specific updates, such as order status changes, to authorized subscribers. In Laravel, you [authorize a private channel](broadcasting.md#authorizing-subscriptions) with a single callback in `src/routes/channels.rs` that returns `true` or `false`.
- **Presence channels** (`presence-*`) build on private channels by tracking which users are currently subscribed. Reverb sends each new subscriber the current member list and notifies other subscribers as members join or leave. You [authorize a presence channel](broadcasting.md#authorizing-subscriptions) in `src/routes/channels.rs` by returning the member's details, and track who is online with Echo's [`useEchoPresence`](broadcasting.md#public-and-presence-channels) hook.
- **Cache channels** (`cache-*`, `private-cache-*`, and `presence-cache-*`) remember the most recent event published to the channel and replay it immediately when a new client subscribes.
- **Client events** (`client-*`) let subscribed browsers send messages, such as typing indicators, to other subscribers on a private or presence channel directly through Reverb without making an HTTP request to your application. Send and receive them with Echo's [`whisper`](broadcasting.md#client-events) helpers.

Reverb doesn't need access to your database or sessions. When a browser subscribes to a private or presence channel, Echo asks your application at `POST /broadcasting/auth`, and Laravel signs the authorization with `REVERB_APP_SECRET` so Reverb can verify it directly. Your application uses the same secret to sign the HTTP requests that publish broadcast events to Reverb.

<a name="installation"></a>
## Installation

The local Reverb server is enabled through the optional `reverb` Cargo feature, which is off by default so applications that don't run it don't compile its dependencies. Add `reverb` to the features your application already enables for `laravel-rust` in `Cargo.toml`:

```toml
[dependencies]
laravel-rust = { version = "0.1", features = ["database-postgres", "redis", "sqs", "reverb"] }
```

Enabling the `reverb` feature registers the `reverb:start` console command in your application. You need this feature only to run `reverb:start` locally. Publishing broadcasts to managed Reverb on [Laravel Cloud](https://laravel.com/cloud) works without it.

<a name="configuration"></a>
## Configuration

Reverb reads its server address and application settings from environment variables in your `.env` file. For most local setups, you need to set only your application credentials and can keep the defaults for everything else.

<a name="application-credentials"></a>
### Application credentials

Before a browser or your application can talk to Reverb, both sides need matching application credentials to verify WebSocket connections and signed broadcast requests. Add `REVERB_APP_ID`, `REVERB_APP_KEY`, and `REVERB_APP_SECRET` to your `.env` file:

```ini
REVERB_APP_ID=my-app-id
REVERB_APP_KEY=my-app-key
REVERB_APP_SECRET=my-app-secret
```

`reverb:start` reads the same three variables that the `reverb` [broadcast connection](broadcasting.md#configuration) uses, so your application and local Reverb server stay in sync without duplicating credentials. Set all three values before starting the server, or `reverb:start` exits with an error.

Keep `REVERB_APP_SECRET` on the server. Browsers need only `REVERB_APP_KEY`, which your `.env` file exposes to Vite as `VITE_REVERB_APP_KEY`. To learn how to enable `BROADCAST_CONNECTION=reverb` and configure Echo in the browser, check out the [broadcasting guide](broadcasting.md#installing-echo).

<a name="server-address"></a>
### Server address

By default, Reverb listens on `0.0.0.0` and port `8080` so it accepts connections on every network interface. If port `8080` is already in use on your machine or you want to bind only to loopback, set `REVERB_SERVER_HOST` and `REVERB_SERVER_PORT` in your `.env` file.

Keep `REVERB_SERVER_HOST` and `REVERB_SERVER_PORT` distinct from `REVERB_HOST` and `REVERB_PORT`. `REVERB_SERVER_HOST` and `REVERB_SERVER_PORT` tell `reverb:start` which address to bind to, while `REVERB_HOST` and `REVERB_PORT` tell your application and browsers where to connect. For example, Reverb may listen on `0.0.0.0:8080` while your application and browsers connect to `localhost:8080`:

```ini
REVERB_SERVER_HOST=0.0.0.0
REVERB_SERVER_PORT=8080

REVERB_HOST=localhost
REVERB_PORT=8080
```

You may also configure two optional server settings in `.env` when your local setup needs them:

| Variable | Default | Purpose |
| --- | --- | --- |
| `REVERB_SERVER_PATH` | Empty | Prefixes every Reverb route with a path, such as `/reverb`, when a reverse proxy forwards a subpath to Reverb. |
| `REVERB_MAX_REQUEST_SIZE` | `10000` | Sets the largest HTTP API request body Reverb accepts, in bytes. Larger requests receive a `413` response. |

<a name="tls"></a>
### TLS

When your local application serves pages over HTTPS, browsers block insecure `ws://` connections from those pages. You may have `reverb:start` serve `wss://` and `https://` directly by pointing `REVERB_SERVER_TLS_CERT` at a PEM certificate file in your `.env` file.

Your application's `reverb` broadcaster trusts your operating system's certificate store, so a certificate signed by a locally trusted certificate authority works for both browsers and your application. For example, you may install a local certificate authority and generate a `localhost` certificate in your application's root directory with [mkcert](https://github.com/FiloSottile/mkcert):

```shell
mkcert -install
mkcert localhost
```

`mkcert localhost` creates `localhost.pem` and `localhost-key.pem`. Point `REVERB_SERVER_TLS_CERT` and `REVERB_SERVER_TLS_KEY` at those files in `.env`, set `REVERB_HOST` to a hostname the certificate covers, and set `REVERB_SCHEME` to `https`:

```ini
REVERB_SERVER_TLS_CERT=localhost.pem
REVERB_SERVER_TLS_KEY=localhost-key.pem

REVERB_HOST=localhost
REVERB_SCHEME=https
```

With `REVERB_SCHEME=https`, Echo connects over `wss://` and your application publishes broadcasts over `https://`. When `REVERB_SERVER_TLS_CERT` is set, `reverb:start` accepts only TLS connections on its port and prints `Reverb running at wss://…` when it starts.

Relative paths resolve against your application's base path, and the certificate file may hold intermediate certificates after the server's certificate. You need `REVERB_SERVER_TLS_KEY` only when the private key is in a separate file. When `REVERB_SERVER_TLS_KEY` is unset, `reverb:start` reads the key from the certificate file. If the certificate file holds no key, `reverb:start` exits with an error that tells you to set `REVERB_SERVER_TLS_KEY`.

<a name="allowed-origins"></a>
### Allowed origins

By default, Reverb accepts WebSocket connections from any origin (`*`). If you want to mirror stricter origin rules while developing locally, set `REVERB_APP_ALLOWED_ORIGINS` to a comma-separated list of hostnames:

```ini
REVERB_APP_ALLOWED_ORIGINS=localhost,*.myapp.test
```

Reverb compares each entry against the hostname of the browser's `Origin` header, so list hostnames rather than full URLs with schemes or ports. A `*` wildcard matches any sequence of characters in the hostname. For example, `*.myapp.test` allows `http://app.myapp.test:5173`, and it rejects both `https://myapp.test` and connections without an `Origin` header.

<a name="connection-timeouts-and-limits"></a>
### Connection timeouts and limits

Reverb checks that idle connections are still alive and caps message sizes and subscriptions for each application. The defaults work for most local development, and you may override any of them in `.env`:

| Variable | Default | Purpose |
| --- | --- | --- |
| `REVERB_APP_PING_INTERVAL` | `60` | Seconds a connection may stay silent before Reverb pings it. If the connection stays silent for that long again, Reverb closes it. |
| `REVERB_APP_ACTIVITY_TIMEOUT` | `30` | Seconds browsers wait without hearing from Reverb before sending a ping. |
| `REVERB_APP_MAX_MESSAGE_SIZE` | `10000` | Largest WebSocket message a browser may send, in bytes. |
| `REVERB_APP_MAX_CONNECTIONS` | No limit | Maximum simultaneous open WebSocket connections for the application. With [scaling](#shared-state) on, the limit covers the application's connections on all servers. |
| `REVERB_APP_MAX_CHANNELS_PER_CONNECTION` | `1000` | Maximum channels a single browser connection may subscribe to at once. |

<a name="client-events"></a>
### Client events

When browsers send [client events](broadcasting.md#client-events) such as typing indicators with Echo's `whisper` method, Reverb relays those `client-` events directly to the other subscribers on the channel. The `REVERB_APP_ACCEPT_CLIENT_EVENTS_FROM` variable controls which connections may send them:

- `members` (default): Allows only connections subscribed to the channel to send client events. On presence channels, Reverb attaches the sender's presence `user_id` so a browser cannot impersonate another member.
- `all`: Allows any open connection to send client events, even if it is not subscribed to the channel.
- `none`: Disables client events and replies to each one with an error.

For example, to turn off client events for your local application, set the variable to `none` in `.env`:

```ini
REVERB_APP_ACCEPT_CLIENT_EVENTS_FROM=none
```

<a name="rate-limiting"></a>
### Rate limiting

Reverb can cap how many messages each browser connection may send in a time window. Rate limiting is off by default, and you may turn it on in `.env` when testing how your frontend handles throttled connections:

```ini
REVERB_APP_RATE_LIMITING_ENABLED=true
REVERB_APP_RATE_LIMIT_MAX_ATTEMPTS=60
REVERB_APP_RATE_LIMIT_DECAY_SECONDS=60
REVERB_APP_RATE_LIMIT_TERMINATE=false
```

Each window starts when a connection sends its first message and lasts for `REVERB_APP_RATE_LIMIT_DECAY_SECONDS` seconds (default `60`). Within that window, a connection may send up to `REVERB_APP_RATE_LIMIT_MAX_ATTEMPTS` messages (default `60`). When a connection exceeds the limit, Reverb replies with a rate-limit error and leaves the connection open by default. Set `REVERB_APP_RATE_LIMIT_TERMINATE=true` to close the connection instead.

<a name="metrics-address"></a>
### Metrics address

Reverb can report [metrics](#metrics) about its connections, channels, and messages for Prometheus to scrape. Metrics are off by default. To turn them on, set `REVERB_METRICS_ENABLED` in your `.env` file:

```ini
REVERB_METRICS_ENABLED=true
```

Reverb serves its metrics on their own address rather than on the port browsers connect to, so you can expose the WebSocket port publicly while keeping the metrics private:

| Variable | Default | Purpose |
| --- | --- | --- |
| `REVERB_METRICS_ENABLED` | `false` | Serves Reverb's metrics at `/metrics` on the metrics address. |
| `REVERB_METRICS_HOST` | `127.0.0.1` | The address the metrics listen on. Set it to an address your Prometheus server can reach, such as a private network interface. |
| `REVERB_METRICS_PORT` | `9464` | The port the metrics listen on. |

<a name="scaling"></a>
### Scaling

One Reverb server keeps its connections and channels in its own memory, so an event published to one server reaches only the browsers connected to that server. To run several Reverb servers behind a load balancer, turn scaling on. The servers then share their events over [Redis](redis.md), and an event reaches its subscribers whichever server they're connected to.

Scaling needs the `redis` Cargo feature alongside `reverb`. Set `REVERB_SCALING_ENABLED` in the `.env` file of every server:

```ini
REVERB_SCALING_ENABLED=true
```

Reverb publishes and subscribes on one Redis channel, using one of your application's [Redis connections](redis.md#configuration):

| Variable | Default | Purpose |
| --- | --- | --- |
| `REVERB_SCALING_ENABLED` | `false` | Shares the server's events with the other servers on the scaling channel. |
| `REVERB_SCALING_CONNECTION` | `default` | The name of the Redis connection Reverb publishes and subscribes on. |
| `REVERB_SCALING_CHANNEL` | `reverb` | The Redis channel the servers share. |
| `REVERB_SCALING_TIMEOUT` | `2` | How many seconds a server waits for the others to answer what the [HTTP API](#cluster-wide-http-api) asks about the cluster. |

Every server of a cluster needs the same Redis server, the same scaling channel, and the same applications, since a server ignores the events of an application it doesn't serve. Give each cluster that shares a Redis server its own `REVERB_SCALING_CHANNEL`. The connection must reach a single Redis or Valkey server, because a Redis Cluster connection can't subscribe. Reverb also keeps the [state the servers share](#shared-state) on that connection, in its database, under keys that start with the scaling channel's name.

With scaling on, the servers share:

- Events your application publishes, through any server's HTTP API, including the `socket_id` that keeps an event from its sender.
- [Client events](#client-events), such as whispers.
- Requests to terminate a user's connections, which close that user's connections on every server. The server that receives the request closes its own connections first and publishes the request to the others straight away, ahead of its queued events. If it can't publish it, it answers `503` instead of `200`, so your application knows the user may still be connected to another server and can send the request again.
- What the [HTTP API](#cluster-wide-http-api) reports about channels and connections, which any server answers for the whole cluster.
- The [members of presence channels](#shared-state), so a new subscriber receives the members on every server, and a user who is connected to several servers joins and leaves once.
- The [latest event of each cache channel](#cache-channels-across-servers), which a new subscriber receives whichever server it connects to.
- The `REVERB_APP_MAX_CONNECTIONS` [limit](#the-connection-limit-across-servers), which counts the application's connections on all servers.

The events that one server publishes on a channel arrive in the order it published them, on every server. Events on different channels, and events published through different servers, arrive in no particular order. A presence channel's `member_added` and `member_removed` messages arrive on every server in the order the members joined and left, whichever servers they're connected to. When a user's only connection closes while another one opens, subscribers may receive `member_removed` followed by `member_added` for that user. They aren't left without the user, since the two messages arrive in that order.

A server queues what it publishes, and publishes the queue in the background. When the queue is full, or a publish fails, the events concerned go straight to that server's own connections, where they can arrive ahead of events that are still waiting in the queue. A server that stops doesn't publish what's still in its queue, so the other servers miss those events.

Every server gives its connections socket IDs that start with a random 64-bit number the server picks when it starts, such as `11400714819323198485.42`. Two servers of a cluster therefore don't hand out the same socket ID, and the `socket_id` that keeps an event from its sender skips that one connection whichever server it's on. The servers don't need Redis to agree on these numbers.

<a name="shared-state"></a>
#### Shared state

With scaling on, Redis holds one member list for each presence channel. When a connection subscribes or leaves, its server runs a Lua script that updates the list and publishes `member_added` or `member_removed` on the scaling channel in the same step. As a result:

- A user's first connection anywhere in the cluster adds them, and their last one removes them. Opening a second tab that lands on another server causes neither message.
- The member list in `pusher_internal:subscription_succeeded` comes from Redis, and includes the members on every server. A channel with more than 10,000 members lists 10,000 of them and reports the full `count`.
- Every server hears of the members who join and leave in the order Redis recorded them.

A new subscriber of a presence or cache channel waits for Redis before it receives `subscription_succeeded`, which normally takes a millisecond or two. Its server holds back the channel's messages in the meantime and sends them right after, so the subscriber misses nothing. It may hear of a change that its member list already reflects: a `member_added` for a member who is already in the list, or a `member_removed` for one who isn't. Pusher clients such as `pusher-js` keep the right members and count in both cases, but `pusher-js` fires `pusher:member_added` a second time for the member, so Echo's `joining` callback can run for a member who was also passed to `here`.

Each server writes a deadline to Redis every five seconds, 15 seconds ahead. A server whose deadline has passed has crashed or lost its network, and the surviving servers remove its connections from the member lists. The script that removes a connection also publishes the `member_removed` it causes, so each member of the lost server leaves once however many servers clean up, and a member who is still connected to another server doesn't leave at all. Expect those members to leave within about 20 seconds of their server going away. A server you stop with `SIGTERM` is cleaned up the same way, so users who reconnect to another server within that time never leave their presence channels.

If a server's deadline passes while it still runs, for example because it couldn't reach Redis for a while, the others remove its members as well. The server notices with its next heartbeat and adds its members again, which the cluster hears as `member_added`.

Reverb stores the following keys, where `reverb` is your `REVERB_SCALING_CHANNEL`, `{app}` is the application's ID preceded by its length, as in `6:my-app`, and `{server}` is the number that starts the server's socket IDs:

| Key | Type | Holds | Expires |
| --- | --- | --- | --- |
| `reverb:presence:roster:{app}:{channel}` | Hash | Each member's `channel_data`, by user ID. | With its last member, or after an hour without a server. |
| `reverb:presence:users:{app}:{channel}` | Hash | Each member's connection count and user ID. | As above. |
| `reverb:presence:node:{server}:{app}:{channel}` | Hash | The user ID of each of one server's connections to the channel, by socket ID. | With the server's last member, when the server is cleaned up, or after an hour. |
| `reverb:node:{server}:presence` | Set | The presence channels a server has members on. | As above. |
| `reverb:nodes` | Sorted set | Each server's deadline. | An hour after the last heartbeat. |
| `reverb:connections:{app}` | Hash | Each server's open connections to the application. | An hour after the last heartbeat. |
| `reverb:cache:{app}:{channel}` | String | A cache channel's latest event. | 30 minutes after the event. |

Every ten minutes, and whenever it may have missed a change, each server sends Redis the members of its presence channels again. That keeps the keys of the channels in use from expiring, and repairs a list that lost a change. Nothing is left behind for good: a cluster that's shut down leaves keys that expire within the hour.

Size your Redis server for one small hash field per presence connection, each presence member's `channel_data` once per channel, and the latest event of each cache channel. Use a server that doesn't evict keys, such as one with the `noeviction` policy, and turn persistence on if your Redis server may restart. If Redis loses these keys, the servers write their members again within ten minutes, and every subscriber then receives a `member_added` for members it already knows.

<a name="cache-channels-across-servers"></a>
#### Cache channels across servers

When your application publishes an event to a cache channel (`cache-*`, `private-cache-*`, or `presence-cache-*`), the server that publishes it also stores it in Redis, in the same transaction. A new subscriber receives that event from Redis whichever server it connects to, even when the channel had no subscribers at the time, or `pusher:cache_miss` when Redis has none.

Redis keeps the event for 30 minutes after it was published, however many subscribers come and go. That differs from a server that doesn't scale, which forgets a cache channel's event as soon as the channel's last subscriber leaves, because the servers don't track when a channel empties across the whole cluster.

Only events your application publishes are stored. A [client event](#client-events) sent on a cache channel is delivered as usual and isn't replayed to later subscribers, since any subscriber could otherwise store data in Redis under channel names of its choosing.

If an event is published while a subscription is in progress, the new subscriber can receive it twice: once as the replayed event, and once as it's delivered.

<a name="the-connection-limit-across-servers"></a>
#### The connection limit across servers

Every five seconds each server reports how many connections it has open for each application, and reads the total of the other servers. A server refuses a new connection with error `4004` when its own connections plus that total reach `REVERB_APP_MAX_CONNECTIONS`.

The limit is approximate. A server works with a total that's up to five seconds old, so during a burst of new connections the cluster can go over the limit by as many connections as the other servers accepted in that time. The connections of a server that crashed stop counting once its deadline has passed.

<a name="when-a-server-falls-behind"></a>
#### When a server falls behind

Each server delivers what it receives from Redis on a few background tasks, one per channel at a time, and keeps a bounded backlog for them. A server that receives events faster than it can deliver them drops the events it has no room for, as it would during a Redis outage, rather than using more and more memory. It logs a warning when it starts dropping and a message once every task has caught up, counts the dropped events under `reverb_scaling_dropped_total{reason="overloaded"}`, and reports its backlog in `reverb_scaling_backlog`.

Two kinds of message are treated differently, because losing them would leave something wrong rather than something missing:

- A request to terminate a user's connections is never dropped. The server carries it out as it reads it from Redis, without queueing it.
- When the server has to drop a presence channel's `member_added` or `member_removed`, its subscribers to that channel would keep a member list that's wrong. The server sends each of them a `pusher:error` with code `4200` and closes their connections with the reason `out_of_sync`. Pusher clients reconnect at once on that code and subscribe again, which gives them the current list.

The backlog that's bounded is Reverb's own. Before it, the Redis client library keeps every message it has read from the socket until Reverb takes it, and that buffer has no limit. Reverb takes each message immediately and does almost nothing with it at that point, so the buffer only grows if a server is starved of CPU altogether. Watch `reverb_scaling_received_total` against `reverb_scaling_published_total` on the other servers if you suspect that.

<a name="cluster-wide-http-api"></a>
#### Cluster-wide HTTP API

With scaling on, the HTTP API's read endpoints describe the whole cluster, whichever server receives the request:

| Request | What it reports for the cluster |
| --- | --- |
| `GET /apps/{id}/connections` | The connections subscribed to at least one channel, on all servers. |
| `GET /apps/{id}/channels` | Every channel with a subscriber on any server, filtered by `filter_by_prefix`, with the `info` attributes merged as below. |
| `GET /apps/{id}/channels/{channel}` | `occupied` when any server has a subscriber, `subscription_count` added up across servers, `user_count` as the number of distinct users, and `cache` as the channel's latest event in Redis. |
| `GET /apps/{id}/channels/{channel}/users` | Each presence member once, even when they're connected to several servers. |
| `POST /apps/{id}/events` and `batch_events` | The same merged attributes for the channels an event's `info` asks about. |

The server that receives the request publishes a question on the scaling channel, and every server publishes its answer there. Redis tells the asking server how many subscribers received the question. Not all of them are servers that will answer: a server that crashed can stay subscribed until Redis notices its connection is dead, which takes minutes, and a tool such as `redis-cli` may be listening. So the asking server waits for as many answers as there are subscribers, but for no more than the number of servers whose [deadline](#shared-state) hasn't passed. The request is answered as soon as that many answers have arrived, which normally takes a few milliseconds.

A cache channel's `cache` is the event Redis holds for it, so every server reports the same one. As on a single server, the API reports `cache` only for a channel that has a subscriber. While the server that receives the request [can't read the shared state](#when-redis-is-unavailable), it reports the event of whichever server answers first with one.

If a subscriber doesn't answer within `REVERB_SCALING_TIMEOUT`, the request is answered with what the other servers reported instead of failing. That happens when a server is stopping or overloaded, in the seconds after a server crashes and before its deadline passes, or during a rolling deploy from a release that doesn't know the question. A server from a release that keeps no deadline isn't waited for, so while such servers are still running, an answer can leave them out without being counted as partial. A server that isn't [sharing state](#when-redis-is-unavailable) itself waits for every subscriber, as it can't tell which are alive. Reverb counts these in `reverb_scaling_partial_answers_total` and logs `Scaling question answered in part` at the `debug` level. While a server isn't subscribed to the scaling channel it can't hear the others, so it answers at once with its own channels and connections, and counts that as a partial answer too.

#### Rolling deploys

A server ignores a message on the scaling channel whose `type` it doesn't know. It counts the message under `reverb_scaling_dropped_total{reason="unsupported"}`, separately from the `invalid` messages it can't read, and carries on. A later release can therefore add messages of its own while servers of this release are still running, so you may deploy the servers of a cluster one at a time.

<a name="when-redis-is-unavailable"></a>
#### When Redis is unavailable

Reverb keeps serving its connections when it can't reach Redis. `reverb:start` starts without Redis and keeps trying to subscribe, waiting up to five seconds between attempts. Each outage logs once why Reverb couldn't subscribe, so a rejected password, for example, shows up in your log. A network can also drop a connection without closing it, which would leave a server waiting on a subscription that never delivers anything. So every five seconds each server pings Redis on its subscription's connection, and when Redis takes more than five seconds to answer, the server logs a warning, counts it in `reverb_scaling_subscription_timeouts_total`, and subscribes again on a new connection. While a server isn't subscribed, or a publish fails, it delivers its events to its own connections only, and it misses the events the other servers publish, since Redis doesn't keep them. A publish can fail after Redis received it, in which case those events also come back from Redis. Each server marks the events it publishes with its own number, recognises them when they come back, and delivers each one to its own connections once. The server logs a warning when its subscription is lost and when it starts delivering only to its own connections, and counts both in its [metrics](#metrics).

A server also stops using the [shared state](#shared-state) while it isn't subscribed, when its heartbeat fails, or when a change it makes in Redis fails or takes more than five seconds. Until its next successful heartbeat, it behaves as a server that doesn't scale:

- A presence channel's new subscribers receive the members connected to that server, and members join and leave as that server sees them. Its subscribers aren't told about the members of other servers, and may see a user leave who is still connected elsewhere.
- A cache channel replays the last event the server itself delivered, and only while the channel has subscribers on that server.
- `REVERB_APP_MAX_CONNECTIONS` limits the server's own connections.

A subscription that was waiting for Redis when it failed is answered the same way, after at most five seconds.

When Redis is back, the server sends it the members of its presence channels again. Members the cluster already knew aren't announced again. A member who joined during the outage is announced to the cluster with `member_added`, which that server's own subscribers receive a second time, and a member who left is removed. Subscribers that were connected during the outage keep the member list they built up until they subscribe again.

After an outage that lasts longer than 15 seconds, every server's deadline has passed. A server therefore doesn't clean up after others until it has shared state for 15 seconds without a break, which gives each of them time to write a new deadline. Reverb logs a warning each time a server stops sharing and a message when it shares again, and counts the former in `reverb_scaling_state_fallbacks_total`.

#### Securing the scaling channel

Reverb verifies your application's signature before it publishes an event, and the other servers trust what they receive on the scaling channel. Anyone who can publish to that channel on your Redis server can therefore send events to your users and close their connections. Restrict access to your Redis server as you would to `REVERB_APP_SECRET`, with a password or ACL and a private network. The same goes for the keys of the [shared state](#shared-state): whoever can write them can change who appears in a presence channel and what a cache channel replays. The messages Reverb publishes carry the application's ID, each event's data, and the channel names and presence user IDs that answer the HTTP API. The keys hold presence members' `channel_data` and the latest event of each cache channel. Neither ever holds the application's secret.

<a name="serving-multiple-applications"></a>
### Serving multiple applications

Environment variables configure one application, and that covers most projects. When you develop two applications side by side on your machine, such as a storefront and an admin dashboard, one local Reverb server can serve both if you register the second application in a `src/config/reverb.rs` [configuration file](configuration.md#config-files).

Start from `Reverb::from_env(env)` to keep your primary application's environment settings, build each extra application with `App::new`, adjust any fields you need, and push it onto `reverb.apps`:

```rust
// src/config/reverb.rs
use laravel::config::reverb::{App, ClientEvents, Reverb};
use laravel::config::{self, Env};

#[config::section]
fn reverb(env: &Env) -> Reverb {
    let mut reverb = Reverb::from_env(env);

    let mut admin = App::new(
        env.require::<String>("ADMIN_REVERB_APP_ID"),
        env.require::<String>("ADMIN_REVERB_APP_KEY"),
        env.require::<String>("ADMIN_REVERB_APP_SECRET"),
    );

    admin.allowed_origins = vec!["admin.myapp.test".into()];
    admin.client_events = ClientEvents::None;

    reverb.apps.push(admin);

    reverb
}
```

Declare `mod reverb;` in `src/config/mod.rs` so your application loads the file.

<a name="running-the-server"></a>
## Running the server

Once you enable the `reverb` feature and set your credentials in `.env`, start the local Reverb server using the `reverb:start` command:

```shell
laravel reverb:start
```

Reverb listens on `0.0.0.0:8080` by default and prints its WebSocket URL when it is ready. Press `Ctrl+C` to stop the server. Reverb closes open connections before exiting.

If you need a different host or port for a single run without changing `.env`, pass `--host` or `--port`:

```shell
laravel reverb:start --host=127.0.0.1 --port=9000
```

If your setup serves Reverb under a path prefix, pass `--path` to override `REVERB_SERVER_PATH` for that run:

```shell
laravel reverb:start --path=/reverb
```

Because Laravel delivers broadcast events through your queue by default, run your web server and [queue worker](queues.md#running-the-worker) in another terminal alongside `laravel reverb:start`. Running [`laravel dev`](development.md#running-your-application-locally) starts the web server, queue worker, and Vite together.

<a name="debugging"></a>
### Debugging

By default, Reverb prints only its startup address. When you troubleshoot a missed event or a failed subscription, pass `--debug` to watch live server activity:

```shell
laravel reverb:start --debug
```

With `--debug` enabled, Reverb prints connections opening and closing, channels being created and removed, channel subscriptions and unsubscriptions, whispers, published events with their recipient counts, and protocol errors.

<a name="monitoring"></a>
## Monitoring

<a name="logs"></a>
### Logs

Whether or not you pass `--debug`, Reverb writes what happens on the server to your application's [log](logging.md) under the `laravel::reverb` target. These entries are emitted at the `debug` level, and each received message at `trace`, so they stay quiet under the default `info` level. To inspect them, raise the target's level in `LOG_LEVEL`:

```ini
LOG_LEVEL=info,laravel::reverb=debug
```

Each entry names the connection by its socket ID in `socket`, and the `channel` and `event` it concerns:

| Message | Level | Fields |
| --- | --- | --- |
| `Reverb server started` | `debug` | `address` |
| `Reverb server stopped` | `debug` | |
| `Connection opened` | `debug` | `socket` |
| `Connection closed` | `debug` | `socket`, `reason` |
| `Connection refused` | `debug` | `code`, `reason` |
| `Connection received an error` | `debug` | `socket`, `code`, `reason` |
| `Channel created` | `debug` | `channel` |
| `Channel removed` | `debug` | `channel` |
| `Connection subscribed` | `debug` | `socket`, `channel` |
| `Connection unsubscribed` | `debug` | `socket`, `channel` |
| `Event published` | `debug` | `event`, `channel`, `recipients` |
| `Client event sent` | `debug` | `socket`, `event`, `channel`, `recipients` |
| `Message received` | `trace` | `socket` |

With [scaling](#scaling) on, Reverb also logs the state of its Redis subscription and of its publishing, once each time it changes:

| Message | Level | Fields |
| --- | --- | --- |
| `Reverb subscribed to the scaling channel` | `info` | `channel` |
| `Reverb couldn't subscribe to the scaling channel, so it keeps trying` | `warn` | `error` |
| `Reverb lost its subscription to the scaling channel, so it's subscribing again` | `warn` | |
| `Reverb's subscription to the scaling channel stopped answering, so it's subscribing again` | `warn` | |
| `Reverb can't publish to the other servers, so events reach this server's connections only` | `warn` | |
| `Reverb is publishing to the other servers again` | `info` | |
| `Reverb receives events faster than it delivers them, so it's dropping some` | `warn` | |
| `Reverb is keeping up with the scaling channel again` | `info` | |
| `Scaling message dropped` | `debug` | `reason` |
| `Scaling question answered in part` | `debug` | `answered`, `expected` |
| `Reverb is sharing its presence members, cache channels, and connection count with the cluster` | `info` | |
| `Reverb can't share its presence members, cache channels, and connection count, so it keeps its own` | `warn` | |
| `Reverb couldn't reach Redis to share its state, so it keeps trying` | `warn` | `error` |
| `Reverb removed the presence members of a server that stopped` | `info` | |

A dropped message's `reason` is `invalid` when Reverb can't read the message, `unknown_app` when the message names an application the server doesn't serve, `unsupported` when the message has a `type` the server doesn't know, as a later release's may, or `duplicate` when the server had already delivered its own event because the publish seemed to fail. A question answered in part reports how many subscribers `answered` out of the `expected` ones that received it. `expected` is missing when the question couldn't be published. Messages dropped because the server [fell behind](#when-a-server-falls-behind) are counted in the metrics, and aren't logged one by one.

Reverb refuses a connection whose application key is unknown, whose origin isn't allowed, or whose application is over its connection limit. Each `pusher:error` message Reverb sends a connection, such as a failed channel authorization, is logged with its Pusher error `code` and the error's message as its `reason`. Reverb doesn't log the `pusher:subscription_error` message that answers a subscription to a channel whose name is too long or that would put the connection over `REVERB_APP_MAX_CHANNELS_PER_CONNECTION`.

An event published to a channel that has no subscribers isn't logged. An event whose only subscriber is the connection that sent it is logged with `recipients` of `0`.

A closed connection's `reason` is one of the following:

| Reason | Why the connection closed |
| --- | --- |
| `client` | The browser closed the connection, or its network connection failed. |
| `stopped` | The server stopped. |
| `terminated` | Your application terminated the user's connections. |
| `slow` | The browser stopped reading, so too many messages were waiting for it. |
| `rate_limited` | The connection went over a [rate limit](#rate-limiting) that closes connections. |
| `pruned` | The connection didn't answer Reverb's ping. |
| `write_timeout` | A write to the connection took longer than ten seconds. |
| `out_of_sync` | A [scaling](#when-a-server-falls-behind) server had to drop a presence member's join or leave, so it closed the channel's connections for them to connect again. |

Log entries never include an event's data, a presence member's details, a channel authorization signature, or your application's secret.

<a name="metrics"></a>
### Metrics

Once you [turn metrics on](#metrics-address), Reverb serves them in the Prometheus text format at `/metrics` on the metrics address, which is `http://127.0.0.1:9464/metrics` by default. `reverb:start` prints the address when it starts. Reverb counts across all the applications it serves, starting from zero each time the server starts:

| Metric | Type | Description |
| --- | --- | --- |
| `reverb_connections` | Gauge | Open connections. |
| `reverb_channels` | Gauge | Channels with subscribers, by `type`: `public`, `private`, or `presence`. |
| `reverb_connections_opened_total` | Counter | Connections opened. |
| `reverb_connections_closed_total` | Counter | Connections closed, by [`reason`](#logs). |
| `reverb_messages_received_total` | Counter | Messages browsers sent to Reverb. |
| `reverb_messages_sent_total` | Counter | Pusher messages Reverb wrote to open connections. WebSocket ping and close frames and the error sent to a refused connection aren't counted. |
| `reverb_events_published_total` | Counter | Events your application published, once for each channel with subscribers the event was published to, even when it reached none of them. Events published to channels without subscribers aren't counted. |
| `reverb_client_events_total` | Counter | Client events Reverb relayed. |
| `reverb_errors_total` | Counter | `pusher:error` messages sent to browsers, by their Pusher error `code`. |
| `reverb_rate_limited_total` | Counter | Messages refused because their connection was over its rate limit. |

With [scaling](#scaling) on, each server also reports how it shares events with the others. A server counts an event in `reverb_events_published_total` and `reverb_client_events_total` when it delivers the event to its own connections, whichever server published it:

| Metric | Type | Description |
| --- | --- | --- |
| `reverb_scaling_connected` | Gauge | `1` while the server is subscribed to the scaling channel, and `0` while it isn't. |
| `reverb_scaling_published_total` | Counter | Messages the server published on the scaling channel. |
| `reverb_scaling_publish_failures_total` | Counter | Messages the server couldn't publish, which reached its own connections only. |
| `reverb_scaling_received_total` | Counter | Messages the server received on the scaling channel, its own included. |
| `reverb_scaling_backlog` | Gauge | Received messages waiting to be delivered to the server's connections. |
| `reverb_scaling_dropped_total` | Counter | Received messages the server ignored, by `reason`: `invalid`, `unknown_app`, `unsupported`, `overloaded` when the server had no room for them, or `duplicate` when the server had already delivered its own event. |
| `reverb_scaling_reconnects_total` | Counter | Times the server subscribed again after losing its subscription. |
| `reverb_scaling_subscription_timeouts_total` | Counter | Times Redis stopped answering on the subscription's connection, so the server replaced it. |
| `reverb_scaling_questions_total` | Counter | Questions the [HTTP API](#cluster-wide-http-api) asked the cluster about its channels and connections. |
| `reverb_scaling_partial_answers_total` | Counter | Questions answered without every server of the cluster. |
| `reverb_scaling_state_shared` | Gauge | `1` while the server uses the [shared state](#shared-state) in Redis, and `0` while it [keeps its own](#when-redis-is-unavailable). |
| `reverb_scaling_state_fallbacks_total` | Counter | Times the server stopped using the shared state and kept its own. |
| `reverb_scaling_connections_elsewhere` | Gauge | Connections the other servers had open when they last reported them, which count towards `REVERB_APP_MAX_CONNECTIONS`. |
| `reverb_scaling_servers_reaped_total` | Counter | Lost servers whose presence members this server removed. |

For example, `reverb_connections_closed_total{reason="slow"}` counts the connections Reverb closed because the browser stopped reading, and `reverb_errors_total{code="4004"}` counts the connections refused because an application was over `REVERB_APP_MAX_CONNECTIONS`.

<a name="production"></a>
## Production

The `reverb:start` server is built for local development, and a single server keeps all connections and channel state in memory. With [scaling](#scaling) on, you can run several servers behind a load balancer: they share their events, presence members, cache channels, and connection limit over Redis, and answer the HTTP API for the whole cluster. A server that stops still closes its connections without handing them over, so browsers reconnect to another server, and the events queued on the stopping server are lost. Its [logs and metrics](#monitoring) show you what the servers you run yourself are doing.

In production, use managed Reverb on [Laravel Cloud](https://laravel.com/cloud), which handles TLS and scaling for you. Point your production `REVERB_APP_ID`, `REVERB_APP_KEY`, `REVERB_APP_SECRET`, `REVERB_HOST`, `REVERB_PORT`, and `REVERB_SCHEME` variables at your Laravel Cloud Reverb cluster, and your application will publish to it without running `reverb:start`.
