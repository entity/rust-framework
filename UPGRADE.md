# Upgrade guide

Each section of this guide covers one minor version of Laravel for Rust and lists the changes to make to your application when you upgrade to it.

Until 1.0, a new minor version, such as 0.2, may change the framework's public API. Cargo treats it as incompatible, so an application that requires `laravel-rust = "0.1"` stays on the newest 0.1 release until you change that requirement. Patch releases, such as 0.1.1, never require changes to your application.

To upgrade, change the `laravel-rust` version in your application's `Cargo.toml`, then work through the section for the new version. Each change says how likely it is to affect your application.

## Upgrading to 0.4 from 0.3

### Reverb

#### The largest request counts its headers

**Likelihood of impact: Medium**

`REVERB_MAX_REQUEST_SIZE` used to limit the body of a request to Reverb's HTTP API. It now limits the whole request, its line and headers included, as PHP Reverb does, and applies to the request a browser opens its WebSocket with as well. A browser sends your site's cookies with that request when Reverb is served from the same domain as your application.

If those cookies and the browser's other headers come to more than the limit, which is 10,000 bytes by default, Reverb answers `413`, and the browser can't connect and keeps trying. Raise the limit in your `.env` file to leave room for them:

```ini
REVERB_MAX_REQUEST_SIZE=32000
```

With [metrics](docs/websockets.md#metrics) on, `reverb_requests_too_large_total{kind="websocket"}` counts the connections Reverb refuses this way, and each one is [logged](docs/websockets.md#logs) as `Request refused as too large` at the `debug` level.

#### Client events on public channels

**Likelihood of impact: Low**

Reverb no longer relays a client event that's sent to a public channel, and answers it with error `4301`, as Pusher does. Echo only offers `whisper` on private and presence channels, so this affects you only if a client of yours calls `trigger` on a public channel itself. Move those events to a private channel, or set `REVERB_APP_PUBLIC_CLIENT_EVENTS=true` to keep relaying them.

#### The `Reverb` and `Tls` configuration structs

**Likelihood of impact: Low**

`laravel::config::reverb::Reverb` has new public fields: `hostname`, `shutdown_timeout`, `shutdown_delay`, `metrics`, and `scaling`. If a [configuration file](docs/websockets.md#serving-multiple-applications) of yours builds one with a struct literal, start from the environment or the defaults instead, and set the fields you need:

```rust
let mut reverb = Reverb::from_env(env);
reverb.port = 6001;
```

`laravel::config::reverb::Tls` gained `min_version` and `client_ca`, and is now `#[non_exhaustive]`, so a struct literal no longer compiles. Build it with `Tls::new`:

```rust
let mut tls = Tls::new("certs/reverb.pem");
tls.key = Some("certs/reverb-key.pem".into());
reverb.tls = Some(tls);
```
