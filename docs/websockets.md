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
- [Restarting and deploying](#restarting-and-deploying)
    - [How a server stops](#how-a-server-stops)
    - [The shutdown timeout](#the-shutdown-timeout)
    - [The shutdown delay](#the-shutdown-delay)
    - [Restarting servers](#restarting-servers)
    - [Rolling deploys](#rolling-deploys)
- [Monitoring](#monitoring)
    - [Logs](#logs)
    - [Metrics](#metrics)
- [Production](#production)
    - [Differences from PHP Reverb](#differences-from-php-reverb)

<a name="introduction"></a>
## Introduction

Laravel ships with Reverb, a WebSocket server so you can build realtime features with [broadcasting](broadcasting.md) and Laravel Echo without running an external service.

For example, while building an order tracking page, you can start Reverb alongside your application, dispatch an `OrderShipped` event from a handler, and watch the update arrive in your browser over a local WebSocket connection.

You run the same server on your machine while you develop and, if you choose to host it yourself, [in production](#production), on one server or on several that share their state over Redis. You may also leave the hosting to managed Reverb on [Laravel Cloud](https://laravel.com/cloud), and switch to it by changing your credentials. To learn how to broadcast events, authorize private and presence channels, and subscribe from the browser with Echo, check out the [broadcasting guide](broadcasting.md).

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

The Reverb server is enabled through the optional `reverb` Cargo feature, which is off by default so applications that don't run it don't compile its dependencies. Add `reverb` to the features your application already enables for `laravel-rust` in `Cargo.toml`:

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

You may also configure four optional server settings in `.env` when your setup needs them:

| Variable | Default | Purpose |
| --- | --- | --- |
| `REVERB_SERVER_PATH` | Empty | Prefixes every Reverb route with a path, such as `/reverb`, when a reverse proxy forwards a subpath to Reverb. |
| `REVERB_MAX_REQUEST_SIZE` | `10000` | Sets the largest HTTP request Reverb accepts, in bytes. Larger requests receive a `413` response. |
| `REVERB_SERVER_SHUTDOWN_TIMEOUT` | `4` | How many seconds the server may take to [stop](#the-shutdown-timeout) once it's told to. |
| `REVERB_SERVER_SHUTDOWN_DELAY` | `0` | How many seconds the server [keeps serving](#the-shutdown-delay) after it's told to stop, while its health check fails. |

`REVERB_MAX_REQUEST_SIZE` counts a request's line and headers along with its body, for the HTTP API your application publishes through and for the request a browser opens its WebSocket with. A browser sends your site's cookies with that request when Reverb is on the same domain, so raise the limit if your cookies are large and browsers are answered `413` instead of connecting. A browser that's refused this way keeps trying and never says why, so Reverb counts each refusal in [`reverb_requests_too_large_total`](#metrics) and [logs](#logs) it as `Request refused as too large`.

Reverb also reads `REVERB_HOST`, the hostname your application and browsers connect to. `reverb:start` shows it when it starts, and warns you when the server's [TLS certificate](#tls) doesn't cover it. Pass `--hostname` to name another one for a single run.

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

Two more variables decide which connections the server accepts over TLS:

| Variable | Default | Purpose |
| --- | --- | --- |
| `REVERB_SERVER_TLS_MIN_VERSION` | `1.2` | The oldest TLS version the server accepts: `1.2` or `1.3`. |
| `REVERB_SERVER_TLS_CLIENT_CA` | Unset | A PEM file of certificate authorities. When set, the server only accepts connections that present a certificate one of them signed, from browsers and from your application alike. |

Only set `REVERB_SERVER_TLS_CLIENT_CA` when everything that connects to the server presents a client certificate. Laravel's own [`reverb` broadcaster](broadcasting.md#configuration) doesn't present one, and neither does a browser that hasn't been given one, nor a load balancer's health check of `GET /up`. So with the variable set, your application can no longer publish events to this server directly, and the server looks unhealthy to a balancer that checks it over TLS. The option is for a server that sits behind a proxy or a service mesh that makes the mutual TLS connections on behalf of your application and browsers, or that's published to by a client of your own that has a certificate.

Reverb never serves TLS 1.1 or older, and can't read a private key that's protected by a passphrase. It doesn't look for a certificate that Laravel Herd or Valet generated for `REVERB_HOST`, as PHP Reverb does, so point `REVERB_SERVER_TLS_CERT` at the certificate you want it to serve.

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
| `REVERB_APP_MAX_LISTED_MEMBERS` | Unset | How many members of a [presence channel](broadcasting.md#public-and-presence-channels) Reverb lists for a new subscriber. |

A connection that would put its application over `REVERB_APP_MAX_CONNECTIONS` is refused with error `4004`, whatever its origin, and one from an origin that isn't allowed with error `4009`.

Reverb doesn't limit how many members a presence channel has. `REVERB_APP_MAX_LISTED_MEMBERS` limits how many of them a new subscriber is sent, since a list of every member of a very large channel is a large message to build for each subscriber. A channel with more members still accepts subscribers, reports its full member `count`, and tells every subscriber of the members who join and leave. Echo's `here` callback then receives the listed members only. `pusher-js` keeps its own count from that message: it adds one for a member it didn't know who joins, and only takes one off when a member it has listed leaves. So when a member who wasn't listed leaves, its `members.count` stays one too high, until the browser subscribes again. When the variable is unset, a server on its own lists every member, and servers that [scale](#shared-state) list 10,000. Pusher's hosted service, by comparison, [documents](https://pusher.com/docs/channels/using_channels/presence-channels/) a maximum of 100 members for a presence channel.

<a name="client-events"></a>
### Client events

When browsers send [client events](broadcasting.md#client-events) such as typing indicators with Echo's `whisper` method, Reverb relays those `client-` events directly to the other subscribers on the channel. The `REVERB_APP_ACCEPT_CLIENT_EVENTS_FROM` variable controls which connections may send them:

- `members` (default): Allows only connections subscribed to the channel to send client events. On presence channels, Reverb attaches the sender's presence `user_id` so a browser cannot impersonate another member.
- `all`: Allows any open connection to send client events, even if it is not subscribed to the channel.
- `none`: Disables client events and replies to each one with an error.

By default, Reverb only relays client events on private and presence channels, as Pusher does. Anyone may subscribe to a public channel without your application's approval, so a client event sent to one is answered with error `4301` and reaches nobody. Echo only offers `whisper` on private and presence channels.

PHP Reverb relays client events on public channels too. If you're switching from it and your browsers rely on that, set `REVERB_APP_PUBLIC_CLIENT_EVENTS`:

```ini
REVERB_APP_PUBLIC_CLIENT_EVENTS=true
```

`REVERB_APP_ACCEPT_CLIENT_EVENTS_FROM` still decides who may send them, so with `members` a connection has to subscribe to the public channel first, which anyone can. A client event on a public [cache channel](#cache-channels-across-servers) reaches the channel's subscribers and is never replayed to later ones.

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

Turn it on for any server that browsers you don't control can reach. Every message a browser sends counts: subscriptions, client events, and pings. Without a limit, one connection can subscribe and unsubscribe, or send client events, as fast as its network allows. With [scaling](#scaling) on, each of those also costs a round trip to Redis or a message to every server.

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

A server queues what it publishes, and publishes the queue in the background. When the queue is full, or a publish fails, the events concerned go straight to that server's own connections, where they can arrive ahead of events that are still waiting in the queue. Client events wait in a smaller queue of their own, and each server delivers no more than a set share of them at a time, so a browser that floods a channel with client events can't crowd out your application's events or the members who join and leave. The client events a server has no room for reach that server's own connections only, or are dropped by the server that receives them and counted under `reverb_scaling_dropped_total{reason="overloaded"}`. A client event and an application event on the same channel may arrive in either order. A server that [stops](#how-a-server-stops) publishes what's still in its queue first.

Every server gives its connections socket IDs that start with a random 64-bit number the server picks when it starts, followed by a random 64-bit number for the connection, such as `11400714819323198485.7265418300912657041`. Two servers of a cluster therefore don't hand out the same socket ID, and the `socket_id` that keeps an event from its sender skips that one connection whichever server it's on. The servers don't need Redis to agree on these numbers. A browser can't work out another connection's socket ID from its own, so it can't name one to make that connection miss an event.

<a name="shared-state"></a>
#### Shared state

With scaling on, Redis holds one member list for each presence channel. When a connection subscribes or leaves, its server runs a Lua script that updates the list and publishes `member_added` or `member_removed` on the scaling channel in the same step. As a result:

- A user's first connection anywhere in the cluster adds them, and their last one removes them. Opening a second tab that lands on another server causes neither message.
- The member list in `pusher_internal:subscription_succeeded` comes from Redis, and includes the members on every server. A channel with more than 10,000 members lists 10,000 of them, or as many as [`REVERB_APP_MAX_LISTED_MEMBERS`](#connection-timeouts-and-limits) says, and reports the full `count`.
- Every server hears of the members who join and leave in the order Redis recorded them.

A new subscriber of a presence or cache channel waits for Redis before it receives `subscription_succeeded`, which normally takes a millisecond or two. A server makes every change it has waiting for a channel in one step, and reads the member list once for all of that channel's new subscribers. Of a connection that subscribes and unsubscribes over and over, only its last change counts each time the server gets to the channel, so such a connection can't make Redis read the member list for every message it sends. Its server holds back the channel's messages in the meantime and sends them right after, so the subscriber misses nothing. It may hear of a change that its member list already reflects: a `member_added` for a member who is already in the list, or a `member_removed` for one who isn't. Pusher clients such as `pusher-js` keep the right members and count in both cases, but `pusher-js` fires `pusher:member_added` a second time for the member, so Echo's `joining` callback can run for a member who was also passed to `here`.

Each server writes a deadline to Redis every five seconds, 15 seconds ahead. A server whose deadline has passed has crashed or lost its network, and the surviving servers remove its connections from the member lists. The script that removes a connection also publishes the `member_removed` it causes, so each member of the lost server leaves once however many servers clean up, and a member who is still connected to another server doesn't leave at all. Expect those members to leave within about 20 seconds of their server going away. A server you stop with `SIGTERM` doesn't wait for that: it [removes its own connections](#how-a-server-stops) from the member lists the same way before it exits, along with its deadline.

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
| `reverb:cache:{app}:{channel}` | String | A cache channel's latest event. | 30 minutes after the event, or after a server last had a subscriber on the channel. |

Every ten minutes, and after any time it [couldn't use the shared state](#when-redis-is-unavailable), each server sends Redis the members of its presence channels again. That keeps the keys of the channels in use from expiring, and repairs a list that lost a change. When a server only missed a change to one channel, because it had no room to queue it, it sends that channel's members again and no other's. These repairs wait in a queue of their own, so they never take the room of the members who join and leave.

Each server writes its deadline on a task that does nothing else, so a server that's busy repairing channels or cleaning up after others isn't taken for stopped. A server only writes its deadline while it's subscribed to the scaling channel. One that has lost its subscription for longer than 15 seconds is cleaned up by the others, as it can't hear who joins and leaves, and takes its place back as soon as it's subscribed again. Nothing is left behind for good: a cluster that's shut down leaves keys that expire within the hour.

Size your Redis server for one small hash field per presence connection, each presence member's `channel_data` once per channel, and the latest event of each cache channel. Use a server that doesn't evict keys, such as one with the `noeviction` policy, and turn persistence on if your Redis server may restart. If Redis loses these keys, the servers write their members again within ten minutes, and every subscriber then receives a `member_added` for members it already knows.

Keep that Redis server responsive. A server's heartbeat shares one Redis connection with the rest of what the server writes, and Redis runs one command at a time, so a heartbeat waits behind whatever Redis is busy with: a slow command from another application on the same Redis server, or Reverb's own cleanup after a large server stopped, which it does 1,024 connections at a time. A heartbeat that takes longer than five seconds has the server [keep its own state](#when-redis-is-unavailable) until the next one succeeds, and three in a row have the others take it for stopped. A connection of its own for the heartbeat wouldn't change that, since the wait is in Redis.

<a name="cache-channels-across-servers"></a>
#### Cache channels across servers

When your application publishes an event to a cache channel (`cache-*`, `private-cache-*`, or `presence-cache-*`), the server that publishes it also stores it in Redis, in the same step as it publishes it, so the event Redis keeps for a channel is the last one the servers received for it, whichever servers publish to the channel at the same moment. A Redis server that has run out of memory refuses to store the event, and still delivers it and the events published along with it. Reverb logs a warning when that starts and a message when Redis stores the events again. A new subscriber receives that event from Redis whichever server it connects to, even when the channel had no subscribers at the time, or `pusher:cache_miss` when Redis has none.

Redis keeps the event for 30 minutes after it was published, however many subscribers come and go, and for longer while a server has a subscriber on the channel: every ten minutes each server extends the events of the cache channels it has subscribers on by another 30 minutes. That differs from a server that doesn't scale, which forgets a cache channel's event as soon as the channel's last subscriber leaves, because the servers don't track when a channel empties across the whole cluster.

The subscribers of cache channels that aren't presence channels wait apart from the changes to presence channels. Those who wait at the same moment are answered from one read, so a crowd of anonymous subscribers on a public cache channel doesn't hold up the members who join and leave.

Only events your application publishes are stored. A [client event](#client-events) sent on a cache channel is delivered as usual and isn't replayed to later subscribers, since any subscriber could otherwise store data in Redis under channel names of its choosing.

If an event is published while a subscription is in progress, the new subscriber can receive it twice: once as the replayed event, and once as it's delivered.

<a name="the-connection-limit-across-servers"></a>
#### The connection limit across servers

Every five seconds each server reports how many connections it has open for each application, and reads the total of the other servers. A server refuses a new connection with error `4004` when its own connections plus that total reach `REVERB_APP_MAX_CONNECTIONS`.

The limit is approximate. A server works with a total that's up to five seconds old, so during a burst of new connections the cluster can go over the limit by as many connections as the other servers accepted in that time. The connections of a server that crashed stop counting once its deadline has passed. A server that [stops](#how-a-server-stops) removes its count before it exits, so its connections stop counting with the other servers' next heartbeat.

<a name="when-a-server-falls-behind"></a>
#### When a server falls behind

Each server delivers what it receives from Redis on a few background tasks, one per channel at a time, and keeps a bounded backlog for them. A server that receives events faster than it can deliver them drops the events it has no room for, as it would during a Redis outage, rather than using more and more memory. It logs a warning when it starts dropping and a message once every task has caught up, counts the dropped events under `reverb_scaling_dropped_total{reason="overloaded"}`, and reports its backlog in `reverb_scaling_backlog`.

Two kinds of message are treated differently, because losing them would leave something wrong rather than something missing:

- A request to terminate a user's connections is never dropped. The server carries it out as it reads it from Redis, without queueing it.
- When the server has to drop a presence channel's `member_added` or `member_removed`, its subscribers to that channel would keep a member list that's wrong. The server reads the channel's members from Redis and sends them to each of those subscribers in a new `pusher_internal:subscription_succeeded` message, once for however many changes it dropped in the meantime. `pusher-js` replaces its member list with it and fires `pusher:subscription_succeeded` again, so Echo's `here` callback runs with the current members, and so does a callback you passed to Echo's `subscribed`: don't do there what should happen once per connection. Other Pusher client libraries may not expect a second `subscription_succeeded` for a channel, and keep the list they had. The server sends the list in its place among the channel's messages: after the members who joined and left before it read the list, and before those who do afterwards. The connections stay open, so a server that's behind isn't given reconnects to deal with as well. A server with no subscriber on the channel reads nothing. Reverb counts each list it sends this way in `reverb_scaling_members_resent_total`.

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

<a name="messages-from-other-releases"></a>
#### Messages from other releases

A server ignores a message on the scaling channel whose `type` it doesn't know. It counts the message under `reverb_scaling_dropped_total{reason="unsupported"}`, separately from the `invalid` messages it can't read, and carries on. A later release can therefore add messages of its own while servers of this release are still running, so you may [deploy the servers of a cluster one at a time](#rolling-deploys). A server of a release that doesn't know [`reverb:restart`](#restarting-servers) ignores its message in this way, and keeps running.

<a name="when-redis-is-unavailable"></a>
#### When Redis is unavailable

Reverb keeps serving its connections when it can't reach Redis. `reverb:start` starts without Redis and keeps trying to subscribe, waiting up to five seconds between attempts. Each outage logs once why Reverb couldn't subscribe, so a rejected password, for example, shows up in your log. A network can also drop a connection without closing it, which would leave a server waiting on a subscription that never delivers anything. So every five seconds each server pings Redis on its subscription's connection, and when Redis takes more than five seconds to answer, the server logs a warning, counts it in `reverb_scaling_subscription_timeouts_total`, and subscribes again on a new connection. While a server isn't subscribed, or a publish fails, it delivers its events to its own connections only, and it misses the events the other servers publish, since Redis doesn't keep them. A publish can fail after Redis received it, in which case those events also come back from Redis. Each server marks the events it publishes with its own number, recognises them when they come back, and delivers each one to its own connections once. The server logs a warning when its subscription is lost and when it starts delivering only to its own connections, and counts both in its [metrics](#metrics).

A server also stops using the [shared state](#shared-state) while it isn't subscribed, when its heartbeat fails, or when a change it makes in Redis fails or takes more than five seconds. Until its next successful heartbeat, it behaves as a server that doesn't scale:

- A presence channel's new subscribers receive the members connected to that server, and members join and leave as that server sees them. Its subscribers aren't told about the members of other servers, and may see a user leave who is still connected elsewhere.
- A cache channel replays the last event the server itself delivered, and only while the channel has subscribers on that server.
- `REVERB_APP_MAX_CONNECTIONS` limits the server's own connections.

A subscription that was waiting for Redis when it failed is answered the same way. That's the only time a subscription waits noticeably: for as long as Redis takes to fail, and five seconds at most when it doesn't answer at all.

A member who subscribed while their server couldn't use the shared state was announced by that server alone. When their last connection on that server leaves before the server has sent Redis its members again, the server still tells Redis who left, and Redis publishes `member_removed` unless the member is connected to another server.

When Redis is back, the server sends it the members of its presence channels again. Members the cluster already knew aren't announced again. A member who joined during the outage is announced to the cluster with `member_added`, which that server's own subscribers receive a second time, and a member who left is removed. Subscribers that were connected during the outage keep the member list they built up until they subscribe again.

After an outage that lasts longer than 15 seconds, every server's deadline has passed. A server therefore doesn't clean up after others until it has shared state for 15 seconds without a break, which gives each of them time to write a new deadline. Reverb logs a warning each time a server stops sharing and a message when it shares again, and counts the former in `reverb_scaling_state_fallbacks_total`.

#### Securing the scaling channel

Reverb verifies your application's signature before it publishes an event, and the other servers trust what they receive on the scaling channel. Anyone who can publish to that channel on your Redis server can therefore send events to your users and close their connections. Restrict access to your Redis server as you would to `REVERB_APP_SECRET`, with a password or ACL and a private network. The same goes for the keys of the [shared state](#shared-state): whoever can write them can change who appears in a presence channel and what a cache channel replays.

By default Reverb uses your application's own `default` Redis connection, so everything that can use that connection is inside this trust boundary: your application, its queue workers, and anything else you gave those credentials. To narrow it, give Reverb a connection of its own with `REVERB_SCALING_CONNECTION`, and a Redis user whose ACL only allows the scaling channel, the keys that start with its name, and the commands Reverb runs:

```
ACL SETUSER reverb on >a-long-password resetchannels &reverb ~reverb:* +@pubsub +@scripting +@string +@hash +@set +@sortedset +@connection +pexpire +exists +time
```

Replace `reverb` in `&reverb` and `~reverb:*` with your `REVERB_SCALING_CHANNEL`. Your application's own Redis user then needs neither the channel nor those keys.
 The messages Reverb publishes carry the application's ID, each event's data, and the channel names and presence user IDs that answer the HTTP API. The keys hold presence members' `channel_data` and the latest event of each cache channel. Neither ever holds the application's secret.

<a name="serving-multiple-applications"></a>
### Serving multiple applications

The `REVERB_APP_*` variables configure one application, and that covers most projects. One Reverb server can serve several, such as a storefront and an admin dashboard, each with its own credentials, allowed origins, limits, client event settings, and rate limit. Register the others in a `src/config/reverb.rs` [configuration file](configuration.md#config-files).

Start from `Reverb::from_env(env)` to keep your primary application's environment settings. `App::from_env_prefixed` reads another application from the same variables under a prefix of your choosing, so `ADMIN_REVERB_APP` reads `ADMIN_REVERB_APP_ID`, `ADMIN_REVERB_APP_KEY`, `ADMIN_REVERB_APP_SECRET`, and any of the other [application variables](#connection-timeouts-and-limits), such as `ADMIN_REVERB_APP_ALLOWED_ORIGINS` and `ADMIN_REVERB_APP_MAX_CONNECTIONS`:

```rust
// src/config/reverb.rs
use laravel::config::reverb::{App, Reverb};
use laravel::config::{self, Env};

#[config::section]
fn reverb(env: &Env) -> Reverb {
    let mut reverb = Reverb::from_env(env);

    reverb.apps.push(App::from_env_prefixed(env, "ADMIN_REVERB_APP"));

    reverb
}
```

Declare `mod reverb;` in `src/config/mod.rs` so your application loads the file.

You may also build an application in code with `App::new`, which starts from the default settings, and set the fields you need before you push it onto `reverb.apps`:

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

Each application needs an ID and a key of its own, since browsers name their application by its key and the HTTP API by its ID. `reverb:start` exits with an error when two applications share either. Channels, presence members, connection limits, and rate limits belong to one application, so two applications can use the same channel names. Reverb's [logs and metrics](#monitoring) name the application they concern, and servers that [scale](#scaling) keep each application's state under its ID.

<a name="running-the-server"></a>
## Running the server

Once you enable the `reverb` feature and set your credentials in `.env`, start the Reverb server using the `reverb:start` command:

```shell
laravel reverb:start
```

Reverb listens on `0.0.0.0:8080` by default and prints its WebSocket URL when it is ready. Press `Ctrl+C` to stop the server. Reverb [tells its connections to connect again](#how-a-server-stops) before exiting.

If you need a different host or port for a single run without changing `.env`, pass `--host` or `--port`:

```shell
laravel reverb:start --host=127.0.0.1 --port=9000
```

If your setup serves Reverb under a path prefix, pass `--path` to override `REVERB_SERVER_PATH` for that run:

```shell
laravel reverb:start --path=/reverb
```

Pass `--hostname` to override `REVERB_HOST`, the hostname Reverb shows when it starts and checks its [TLS certificate](#tls) against:

```shell
laravel reverb:start --hostname=ws.example.com
```

Because Laravel delivers broadcast events through your queue by default, run your web server and [queue worker](queues.md#running-the-worker) in another terminal alongside `laravel reverb:start`. Running [`laravel dev`](development.md#running-your-application-locally) starts the web server, queue worker, and Vite together.

<a name="debugging"></a>
### Debugging

By default, Reverb prints only its startup address. When you troubleshoot a missed event or a failed subscription, pass `--debug` to watch live server activity:

```shell
laravel reverb:start --debug
```

With `--debug` enabled, Reverb prints connections opening and closing, channels being created and removed, channel subscriptions and unsubscriptions, whispers, published events with their recipient counts, and protocol errors.

<a name="restarting-and-deploying"></a>
## Restarting and deploying

<a name="how-a-server-stops"></a>
### How a server stops

A Reverb server stops when it receives `SIGTERM` or `SIGINT` (`Ctrl+C`), or when [`reverb:restart`](#restarting-servers) tells it to. It doesn't drop its connections. From that moment `GET /up` answers `503` instead of `200`. After its [shutdown delay](#the-shutdown-delay), if you've set one, and within its [shutdown timeout](#the-shutdown-timeout), it does the following, in this order:

1. It closes its listening socket, so it accepts no new WebSocket connections or HTTP API requests. Requests that are in progress finish. The [metrics address](#metrics-address) keeps answering until the process exits.
2. It tells its connections to connect again, one after another at an even pace rather than all at once, so the servers that take them over don't receive every browser in the same instant. Each connection first receives the messages already queued for it, and is then closed with the WebSocket close code `4200`, which Reverb logs with the [reason](#logs) `drained`. Until its turn, a connection is served as usual.
3. With [scaling](#scaling) on, it waits up to a second after its last connection has closed, so that the browsers have reached another server. Meanwhile it keeps the presence members of the connections it closed in Redis.
4. With scaling on, it publishes the events that are still in its queue, and makes the presence changes that are still waiting.
5. With scaling on, it takes itself out of the cluster: it removes its connections from the presence member lists, its deadline, and its connection counts from Redis. A member whose only connection was on this server leaves with one `member_removed`, and a member who is connected to another server by then doesn't leave. The other servers don't wait 15 seconds for its deadline to pass, and stop counting its connections towards `REVERB_APP_MAX_CONNECTIONS` with their next heartbeat, within five seconds.
6. It exits with status `0`.

Pusher clients such as `pusher-js`, which Echo uses, reconnect immediately when a connection closes with a code from `4200` to `4299`, and subscribe to their channels again. Once a connection is established they decide that from the close code alone, and wait a second before they reconnect when a connection closes without one. `pusher-js` reports the close as an `error` event with that code, so Reverb doesn't send a `pusher:error` message ahead of it, which would report the same thing twice. Reverb closes with code `4201` when a connection doesn't answer its ping. The browser authorizes its private and presence channels again as it does on any reconnect. A presence member who has subscribed again on another server before step 5 never leaves the channel for the other members, and causes no `member_added` either. One who takes longer leaves, and joins again when they're back. While the stopping server [can't reach Redis](#when-redis-is-unavailable), its members leave as their connections close.

The Pusher protocol doesn't replay events, so a browser misses the events that are published between the moment its server tells it to connect again and the moment it has subscribed on another server, as it does during any reconnect. That's typically a few tens of milliseconds, plus a channel authorization request for private and presence channels. Events that reached the stopping server before a connection's turn are delivered to it first.

On Unix, Reverb also stops on `SIGTSTP` (`Ctrl+Z`), as PHP Reverb does. A suspended server would keep its connections open without serving them, and the rest of its cluster would remove its presence members after 15 seconds while its browsers still believed they were connected.

<a name="the-shutdown-timeout"></a>
### The shutdown timeout

`REVERB_SERVER_SHUTDOWN_TIMEOUT` is how many seconds a server may take to stop, from the signal, or the end of its [shutdown delay](#the-shutdown-delay), to the exit. The default is `4`, which fits within the 5 seconds that Fly.io and many other platforms give a process before they kill it.

```ini
REVERB_SERVER_SHUTDOWN_TIMEOUT=25
```

The server divides that time as follows:

- It keeps the last half of it, but no more than 5 seconds, for what follows the last connection's turn. With the default of 4 seconds that's 2 seconds, and with 25 seconds it's 5. A server that scales gives the first half of that to connections that are slow to close and to step 3, and the second half to steps 4 and 5. A server that doesn't scale gives its connections all of it.
- It spreads the connections' turns over the time before that. It never waits more than 10 milliseconds between two connections, so a server with few connections stops long before the timeout: a development server with three tabs open stops in well under a tenth of a second, or a second later with scaling on. With the default, a server with more than 200 connections uses the whole 2 seconds, however many connections it has.

When the time is up, the server exits regardless. A connection that hasn't closed by then is cut off, and is the only kind logged with the reason `stopped`. Queued events that couldn't be published in time are lost, and a server that couldn't take itself out of the cluster is cleaned up by the others once its deadline passes, as a crashed server is.

A server holding many connections should get a longer timeout, so that it hands them over more slowly: at 25 seconds, 20,000 connections reconnect at 1,000 per second. Set the timeout, plus the [shutdown delay](#the-shutdown-delay) if you use one, below the time your process manager or platform waits before it kills the process, and raise that if you need to:

| Platform | Setting | Default |
| --- | --- | --- |
| Fly.io | `kill_timeout` in `fly.toml` | 5 seconds |
| Docker | `docker stop --time`, or `stop_grace_period` in Compose | 10 seconds |
| Kubernetes | `terminationGracePeriodSeconds` | 30 seconds |
| systemd | `TimeoutStopSec` | 90 seconds |
| Supervisor | `stopwaitsecs` | 10 seconds |

`0` closes every connection at once, without waiting for them to close, for queued events, or to leave the cluster.

<a name="the-shutdown-delay"></a>
### The shutdown delay

A server that's told to stop closes its listening socket, so whatever still sends it connections and requests gets them refused. Few load balancers stop sending the moment a server is told to stop:

- Kubernetes sends `SIGTERM` and removes the pod from its Service's endpoints at the same time, and the proxies learn of the removal a moment later.
- Load balancers that poll a health check, such as AWS's ALB and NLB or Google Cloud's, only take a server out after it has failed several checks in a row.

Until then, a browser that's routed to the stopping server fails to connect and tries again, and an event your application publishes through it fails with a connection error, which Laravel reports as a failed broadcast.

`REVERB_SERVER_SHUTDOWN_DELAY` closes that gap. For that many seconds after the server is told to stop, it serves exactly as before, and only `GET /up` changes: it answers `503` with `{"health":"STOPPING"}`. The load balancer takes the server out meanwhile, and the server then stops as described above, with nothing left to refuse.

```ini
REVERB_SERVER_SHUTDOWN_DELAY=15
REVERB_SERVER_SHUTDOWN_TIMEOUT=10
```

Set the delay to a little more than your load balancer needs to notice: its health check's interval times the number of failures it waits for, plus a few seconds. The delay comes before the shutdown timeout, so the platform has to give the process both: with the settings above, a Kubernetes `terminationGracePeriodSeconds` of 30 leaves five seconds to spare. The default is `0`, which suits a platform whose proxy stops routing to a machine as it stops it, and a server on your own machine.

On Kubernetes you can have the pod wait instead, with a `preStop` hook that sleeps, since Kubernetes sends `SIGTERM` only after the hook. The server then doesn't fail its health check during the wait, which doesn't matter there, as the endpoint is removed regardless. The hook's time counts towards the grace period as the delay does.

A server that's told to [restart](#restarting-servers) waits out the same delay before it stops. A second `SIGTERM` or `Ctrl+C` during the delay ends it, and the server begins to stop at once.

<a name="restarting-servers"></a>
### Restarting servers

Reverb reads its configuration, and your application's code, when it starts. After you change either, restart the running servers with `reverb:restart`:

```shell
laravel reverb:restart
```

Each running server then [stops](#how-a-server-stops) as it does on `SIGTERM`, and exits with status `0`. `reverb:restart` doesn't start the servers again: run them under a process manager that does, such as systemd with `Restart=always`, Supervisor with `autorestart=true`, or a container platform's restart policy. A policy that only restarts failed processes, such as systemd's `Restart=on-failure`, leaves the servers stopped.

How the signal reaches the servers depends on whether they [scale](#scaling):

- With scaling on, `reverb:restart` publishes a `restart` message on the scaling channel, which every subscribed server acts on at once. In the same step it stores the request in Redis under `reverb:restart`, where `reverb` is your `REVERB_SCALING_CHANNEL`, for an hour. A server that wasn't subscribed at that moment, because it was reconnecting to Redis, reads the request with its next heartbeat, within five seconds of reaching Redis again.
- Without scaling, `reverb:restart` stores the request in your application's default [cache store](cache.md) under `laravel:reverb:restart`, and each server reads that key every five seconds, as PHP Reverb does. The store has to be one the server's process shares, such as `database` or `redis`. `reverb:restart` warns you when the default store is `memory`, which only reaches the process that wrote it, and fails when it's `discard`.

With scaling on, `reverb:restart` says how many servers received the message, and warns you when none did. Without it, the command can't tell how many servers read the cache.

Either way, a server only acts on a request that was made after it started, so the servers your process manager starts again don't restart a second time. A server that's running when you run `reverb:restart` restarts when it next reads the request, whatever any clock says.

A server can also read a request for the first time after the request was made, for example because it couldn't reach Redis or the cache when it started. It then compares the time the request carries with the time it started itself, and restarts when the request is the later of the two. With scaling on, both times are measured on the Redis server's clock, so no machine's clock matters. Without scaling, the request carries the time of the machine that ran `reverb:restart`, and the server compares it with its own clock. If that machine's clock is behind the server's by more than the server has been running, the server takes the request for an old one and keeps running. If its clock is ahead, the request seems to come from the future, which the server also takes for one it has seen, since it would otherwise restart every time it started until its own clock caught up. Keep the clocks of those machines in step, with NTP for example, or run `reverb:restart` again once the servers are reachable. Run `reverb:restart` with the same `.env` as the servers, so that it finds the same Redis connection, scaling channel, and cache store.

By default every server begins to stop as soon as it hears of the request, so for a few seconds a cluster has no server accepting connections, and browsers keep retrying until the first one is back. To avoid that, pass `--spread` with a number of seconds, up to 3600:

```shell
laravel reverb:restart --spread=60
```

Each server then waits for a random time of its own, between zero and that many seconds, before it stops. Choose a spread several times longer than a server takes to stop and start again, so that few servers are down at the same moment. The waits are random, so `--spread` makes an overlap unlikely rather than impossible. When you need a guarantee that only one server is down at a time, stop them one by one, as a [rolling deploy](#rolling-deploys) does. A server that receives `SIGTERM` during its wait stops right away.

<a name="rolling-deploys"></a>
### Rolling deploys

With [scaling](#scaling) on, you can replace the servers of a cluster one at a time without your users noticing more than a reconnect:

1. Start a server of the new release, or let your platform do so, and wait until it answers `GET /up`.
2. Send `SIGTERM` to a server of the old release. Its health check fails from that moment, and once your load balancer has stopped routing to it, which the [shutdown delay](#the-shutdown-delay) gives it time for, its browsers reconnect to the other servers over the following seconds.
3. Wait for it to exit, then repeat with the next server.

Most platforms do this for you: Fly.io's `rolling` deploy strategy, a Kubernetes `RollingUpdate`, and similar. Check three things in their configuration:

- The platform's stop timeout is longer than `REVERB_SERVER_SHUTDOWN_DELAY` and `REVERB_SERVER_SHUTDOWN_TIMEOUT` together, as [above](#the-shutdown-timeout). Otherwise the platform kills the server before it has handed its connections over, published its queue, and left the cluster.
- The servers that remain have room for the connections of the one that stops, both in memory and in `REVERB_APP_MAX_CONNECTIONS`. While a server is stopping, its remaining connections still count towards that limit.
- The load balancer's health check uses `GET /up` on the server's own port, and `REVERB_SERVER_SHUTDOWN_DELAY` is longer than the balancer takes to act on a failing check. A stopping server answers `503` there during the delay, and refuses connections on that port afterwards. Without a delay, the browsers and published events that the balancer still sends the server in the meantime are refused.

While you deploy a release that adds the [shared state](#shared-state) to servers of one that doesn't have it, the old servers keep their own member lists. Until the last of them is replaced, a new subscriber on a new server isn't told of the members on the old ones, and a user who is connected to both kinds joins and leaves twice.

Servers of two releases work side by side during the deploy, since each [ignores the scaling messages it doesn't know](#messages-from-other-releases).

A server that doesn't scale has no other server to hand its connections to. It still tells them to connect again as it stops, and they reconnect once its replacement is listening, after `pusher-js` has retried for as long as that takes. Its presence channels and cache channels start empty, since a single server keeps them in memory.

<a name="monitoring"></a>
## Monitoring

<a name="logs"></a>
### Logs

Whether or not you pass `--debug`, Reverb writes what happens on the server to your application's [log](logging.md) under the `laravel::reverb` target. These entries are emitted at the `debug` level, and each received message at `trace`, so they stay quiet under the default `info` level. To inspect them, raise the target's level in `LOG_LEVEL`:

```ini
LOG_LEVEL=info,laravel::reverb=debug
```

Each entry names the connection by its socket ID in `socket`, and the `channel` and `event` it concerns. The entries about connections, channels, and events also carry the ID of their Reverb application in `app`, except for a connection that's refused because its key is unknown:

| Message | Level | Fields |
| --- | --- | --- |
| `Reverb server started` | `debug` | `address` |
| `Reverb server stopped` | `debug` | |
| `Reverb was told to restart` | `info` | `delay_ms` |
| `Reverb was told to stop, and fails its health check until it does` | `info` | `delay` |
| `Request refused as too large` | `debug` | `kind`, `head`, `body`, `limit` |
| `Reverb is stopping, and telling its connections to connect again` | `info` | `connections`, `timeout` |
| `Reverb closed its connections` | `info` | `drained`, `remaining` |
| `Reverb closed its connections and left its cluster` | `info` | `drained`, `remaining`, `flushed`, `deregistered` |
| `Reverb couldn't read the restart signal from the cache, so it keeps trying` | `warn` | `error` |
| `Connection opened` | `debug` | `app`, `socket` |
| `Connection closed` | `debug` | `app`, `socket`, `reason` |
| `Connection refused` | `debug` | `app`, `code`, `reason` |
| `Connection received an error` | `debug` | `app`, `socket`, `code`, `reason` |
| `Channel created` | `debug` | `app`, `channel` |
| `Channel removed` | `debug` | `app`, `channel` |
| `Connection subscribed` | `debug` | `app`, `socket`, `channel` |
| `Connection unsubscribed` | `debug` | `app`, `socket`, `channel` |
| `Event published` | `debug` | `app`, `event`, `channel`, `recipients` |
| `Client event sent` | `debug` | `app`, `socket`, `event`, `channel`, `recipients` |
| `Message received` | `trace` | `app`, `socket` |

A request that's larger than [`REVERB_MAX_REQUEST_SIZE`](#server-address) is logged with its `kind`, which is `websocket` for a request that opens a connection and `api` for any other, and, when the request said how long its body is, the bytes of its line and headers in `head`, of its body in `body`, and the `limit`. The line never includes a header's value.

A server that [stops](#how-a-server-stops) logs how many `connections` it had and its shutdown `timeout` in seconds, and then how many connections it `drained` and how many `remaining` ones hadn't closed in time. A server that scales logs the second line with how many queued messages it `flushed` and whether it `deregistered` from the cluster. A server that's told to [restart](#restarting-servers) logs how long it waits first, in `delay_ms`.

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
| `Reverb can't store the latest event of its cache channels in Redis, so new subscribers may miss it` | `warn` | |
| `Reverb is storing the latest event of its cache channels again` | `info` | |
| `Scaling message dropped` | `debug` | `reason` |
| `Channel members sent again` | `debug` | `channel`, `subscribers` |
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
| `drained` | The server was [stopping or restarting](#how-a-server-stops), and told the browser to connect again. |
| `stopped` | The server stopped before the connection had closed, because its [shutdown timeout](#the-shutdown-timeout) ran out. |
| `terminated` | Your application terminated the user's connections. |
| `slow` | The browser stopped reading, so too many messages were waiting for it. |
| `rate_limited` | The connection went over a [rate limit](#rate-limiting) that closes connections. |
| `pruned` | The connection didn't answer Reverb's ping. |
| `write_timeout` | A write to the connection took longer than ten seconds. |

Log entries never include an event's data, a presence member's details, a channel authorization signature, or your application's secret.

<a name="metrics"></a>
### Metrics

Once you [turn metrics on](#metrics-address), Reverb serves them in the Prometheus text format at `/metrics` on the metrics address, which is `http://127.0.0.1:9464/metrics` by default. `reverb:start` prints the address when it starts. Reverb counts from zero each time the server starts. Every metric in this first table except the last two is reported once for each application the server serves, with the application's ID in its `app` label, as in `reverb_connections{app="my-app-id"}`:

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
| `reverb_errors_total` | Counter | `pusher:error` messages sent to browsers, by their Pusher error `code`. Connections refused for an unknown application key are counted under code `4001` without an `app` label. |
| `reverb_rate_limited_total` | Counter | Messages refused because their connection was over its rate limit. |
| `reverb_draining` | Gauge | `1` once the server is [stopping](#how-a-server-stops) and telling its connections to connect again, and `0` before. |
| `reverb_restart_signals_total` | Counter | Times the server was told to [restart](#restarting-servers), which is `1` from then until the server exits. |
| `reverb_requests_too_large_total` | Counter | Requests refused with `413` as larger than [`REVERB_MAX_REQUEST_SIZE`](#server-address), by `kind`: `websocket` for a request that opens a connection, whose headers alone were too large, or `api` for any other. They aren't counted for an application, since the server refuses them before it looks at which one they're for. |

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
| `reverb_scaling_members_resent_total` | Counter | Times the server sent a presence channel's subscribers its member list again, after it [dropped a member](#when-a-server-falls-behind) who joined or left. |
| `reverb_scaling_flushed_total` | Counter | Queued messages the server published as it [stopped](#how-a-server-stops). |
| `reverb_scaling_deregistered` | Gauge | `1` once the stopping server has taken itself out of the cluster, and `0` before. |

The metrics of a stopping server are served until its process exits, so a scrape during a long shutdown timeout sees `reverb_draining` and `reverb_connections` falling. For example, `reverb_connections_closed_total{reason="slow"}` counts the connections Reverb closed because the browser stopped reading, and `reverb_errors_total{code="4004"}` counts the connections refused because an application was over `REVERB_APP_MAX_CONNECTIONS`.

<a name="production"></a>
## Production

You can host Reverb yourself. A single `reverb:start` server keeps all connections and channel state in memory, which suits local development and applications that one server can carry and that can afford its browsers reconnecting when it restarts. With [scaling](#scaling) on, you can run several servers behind a load balancer: they share their events, presence members, cache channels, and connection limit over Redis, and answer the HTTP API for the whole cluster. You can [restart and deploy](#restarting-and-deploying) such a cluster one server at a time: a server that stops tells its browsers to reconnect, a few at a time, publishes what it has queued, and leaves the cluster before it exits. Its [logs and metrics](#monitoring) show you what the servers you run yourself are doing.

Some things stay with each server, and are worth knowing before you rely on a cluster:

- A connection lives on one server. When that server stops, its browsers reconnect and subscribe again, and miss the events published in the moment between, since the Pusher protocol doesn't replay them.
- A server that crashes, or is killed before its [shutdown timeout](#the-shutdown-timeout), hands nothing over: its browsers notice when their connection drops, the events in its queue are lost, and the other servers remove its presence members about 20 seconds later.
- The servers depend on one Redis or Valkey server. [While it's unavailable](#when-redis-is-unavailable), each server only serves its own connections.
- Rate limits, the ping that checks a connection is alive, and the [metrics](#metrics) are per server, and `REVERB_APP_MAX_CONNECTIONS` is enforced with counts that are up to five seconds old.
- Reverb doesn't terminate TLS for a cluster or balance connections across it: put a load balancer that supports WebSockets in front of the servers.

If you'd rather not run the servers, their load balancer, and their Redis server yourself, use managed Reverb on [Laravel Cloud](https://laravel.com/cloud), which handles TLS and scaling for you. Point your production `REVERB_APP_ID`, `REVERB_APP_KEY`, `REVERB_APP_SECRET`, `REVERB_HOST`, `REVERB_PORT`, and `REVERB_SCHEME` variables at your Laravel Cloud Reverb cluster, and your application will publish to it without running `reverb:start`.

<a name="differences-from-php-reverb"></a>
### Differences from PHP Reverb

Reverb reads the same environment variables as [PHP Reverb](https://laravel.com/docs/reverb) and answers browsers and the HTTP API the same way, so Echo, `pusher-js`, and the Pusher HTTP libraries work with either. It differs on purpose in a few places:

- **Scaling.** The servers of a cluster exchange JSON messages on the scaling channel rather than PHP's serialized objects, so a Rust and a PHP Reverb server can't share a channel. They also keep presence members, cache channels, and the connection limit [together in Redis](#shared-state), where each PHP Reverb server keeps its own. Scaling uses one of your application's [Redis connections](#scaling), named by `REVERB_SCALING_CONNECTION`, rather than Redis settings of its own.
- **Client events on public channels.** They're refused with error `4301` unless you set [`REVERB_APP_PUBLIC_CLIENT_EVENTS`](#client-events), and are never replayed on a public cache channel. PHP Reverb relays them.
- **Presence member lists.** Servers that scale list up to 10,000 members for a new subscriber, or as many as [`REVERB_APP_MAX_LISTED_MEMBERS`](#connection-timeouts-and-limits) says. PHP Reverb lists every member.
- **Malformed requests.** A request to the HTTP API whose body isn't a JSON object is answered `400`, where PHP Reverb answers `500`.
- **Channel order.** `GET /apps/{id}/channels` lists the channels sorted by name. PHP Reverb lists them in the order they were created.
- **Request size.** `REVERB_MAX_REQUEST_SIZE` counts a request's line, headers, and body as PHP Reverb does, measured from the request as Reverb parsed it rather than from the bytes received, so the two can differ by the spaces around a header's value.
- **Several applications.** You add them to the `reverb` section in a [configuration file](#serving-multiple-applications), since there's no `config/reverb.php` to list them in, and there are no custom application providers.
- **TLS.** `REVERB_SERVER_TLS_CERT` and the [variables beside it](#tls) take the place of PHP's `options.tls` stream context. Reverb doesn't find Herd's or Valet's certificate for `REVERB_HOST`, serves TLS 1.2 and 1.3 only, and can't read a private key with a passphrase.
- **Stopping and restarting.** A server [tells its connections to reconnect](#how-a-server-stops) a few at a time instead of closing them all at once, and a cluster hears of `reverb:restart` over its scaling channel. From the moment a server is told to stop, `GET /up` answers `503` instead of `200`, and [`REVERB_SERVER_SHUTDOWN_DELAY`](#the-shutdown-delay) has it serve for a while longer before it begins to stop. PHP Reverb has neither.
- **Monitoring.** Reverb reports [logs and Prometheus metrics](#monitoring) rather than recording to Laravel Pulse or Telescope, so `REVERB_PULSE_INGEST_INTERVAL` and `REVERB_TELESCOPE_INGEST_INTERVAL` have no effect.
- **Where your application connects.** `REVERB_PORT` and `REVERB_SCHEME` default to `8080` and `http` for the [`reverb` broadcaster](broadcasting.md#configuration), which suits a local server, where PHP Reverb's configuration defaults them to `443` and `https`. Set both when your server is behind TLS.
