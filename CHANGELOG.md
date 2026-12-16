# Laravel Rust Changelog

## [Unreleased](https://github.com/laravel/rust-framework/compare/v0.3.0...0.x)

### Unique jobs

Use `#[job(unique)]` to [ignore duplicate dispatches](docs/queues.md#unique-jobs) while a job is waiting or running. Return a `unique_id` to keep one job per record, or use `#[job(unique_for = 1.hours())]` to limit how long the lock lasts. [#1124](https://github.com/laravel/rust-framework/pull/1124)

### Relationship queries

You can now [filter an eager load](docs/model-relationships.md#constraining-eager-loads) and decide whether to keep users who have no matching posts. [#1111](https://github.com/laravel/rust-framework/pull/1111)

| Method | Which users appear? | Which posts load? |
| --- | --- | --- |
| `with_where(User::posts, published)` | All users | Published posts only |
| `with_required(User::posts)` | Users with at least one post | All their posts |
| `with_required_where(User::posts, published)` | Users with at least one published post | Published posts only |

Pass the same condition to `with_count_where` to count matching posts without loading them. If you already have a user or a list of users, `load_where` loads only matching posts.

### Added

* [Transaction observers](docs/database.md#observing-a-transaction) (`db::observe_transaction` and `Transaction::observe`) let you check or await whether a transaction or savepoint committed, rolled back, or ended with an unknown outcome, even if an after-commit callback fails.
* [`context::on_finish` and `context::on_finish_for`](docs/context.md#finish-callbacks) let handlers and packages run async cleanup or flush buffered changes once a request, command, job, scheduled task, background task, or streamed response producer finishes. [#1183](https://github.com/laravel/rust-framework/pull/1183)
* [`chunk_by_id` and `lazy_by_id`](docs/queries.md#chunking-and-streaming) now support UUID, ULID, and string keys. If a page ends with a NULL key, the stream returns an error instead of silently skipping the remaining rows.
* [Conditional validation rules](docs/validation.md#conditional-rules) now match any value in an array, vector, or slice. You may pass enum variants directly, as in `required_if(status, [Status::Shipped, Status::Delivered])`. To keep comparing an entire array, use `required_if(ids, json!([1, 2]))`. [#1201](https://github.com/laravel/rust-framework/pull/1201)
* [`event::has_listeners::<OrderPlaced>()`](docs/events.md#dispatching-events) lets you skip work that only registered listeners need. [#1181](https://github.com/laravel/rust-framework/pull/1181)
* [Batch tests](docs/queues.md#testing-batches) can assert directly on batched jobs, including jobs inside chains within a batch, with `assert_batched_job`, `assert_batched_job_where`, `assert_batched_job_times`, and `batched_jobs`.
* [`View::with_value`](docs/views.md#passing-minijinja-values) passes a `minijinja::Value`, such as an object with methods, to a template without serializing it to JSON. [#1206](https://github.com/laravel/rust-framework/pull/1206)
* [Laravel Precognition](docs/validation.md#precognition) lets Inertia validate fields as users fill out a form. Call `precognitive()` on a route or group to check the rules on `Valid<T>` without running the handler. [#1127](https://github.com/laravel/rust-framework/pull/1127)
* [Optional filters](docs/queries.md#combining-conditions) skip missing values with `eq_if_some` and `contains_if_some`. `db::any_present` joins conditions with `or` and skips the group when none apply.
* [Isolatable commands](docs/console.md#isolatable-commands) let callers pass `--isolated` to skip a command when another instance holds the lock. Use `#[command("reports:generate", isolated)]` to take the lock on every run. [#1123](https://github.com/laravel/rust-framework/pull/1123)
* The [query builder](docs/queries.md#retrieving-rows) now returns a `404` for missing rows when you use `first_or_fail` or `find_or_fail`.
* [`request.bound()`](docs/routing.md#records-in-route-parameters) and [validation rules](docs/validation.md#authorizing-with-a-policy) can infer the route parameter from the model's name in snake case, such as `{blog_post}` for `BlogPost`. You may still name the parameter explicitly.
* [Form inputs](docs/validation.md#adding-rules-from-the-request) can combine `rules = Self::rules` with `anyone`, `authenticated`, or a policy.
* [S3 disks](docs/filesystem.md#s3-compatible-disks) now support `connect_timeout` to limit how long opening a connection takes and `timeout` to limit each request attempt. [#1121](https://github.com/laravel/rust-framework/pull/1121)
* [Mail tests](docs/mail.md#testing) can check recipients with `assert_sent_to` and `assert_queued_to`.
* [Authentication events](docs/authentication.md#events) let you listen for logins, lockouts, logouts, password resets, and email verification. You can also dispatch `Registered` from your sign-up handler. [#411](https://github.com/laravel/rust-framework/pull/411)
* [`auth.attempt(...).throttle(limit)`](docs/authentication.md#throttling-login-attempts) limits login attempts by email address or username and IP address. A successful login clears the count.
* [`attach_missing`](docs/model-relationships.md#attaching-and-syncing-join-rows) adds missing links to a many-to-many relationship and keeps existing links. If you pass join row values, Laravel writes them on both new and existing links. [#706](https://github.com/laravel/rust-framework/pull/706), [#1118](https://github.com/laravel/rust-framework/pull/1118)
* [Request guards](docs/authentication.md#fallback-guards) can try another guard with `or`, fall back to the session with `or_session`, or allow guests with `optional`. Handlers can extract `Option<Authenticated<User>>` to accept guests. [#548](https://github.com/laravel/rust-framework/pull/548), [#656](https://github.com/laravel/rust-framework/pull/656)
* `remember_for` sets how long remembered logins last. `logout_current_device` signs the user out on this device without invalidating remembered logins elsewhere. [#790](https://github.com/laravel/rust-framework/pull/790), [#383](https://github.com/laravel/rust-framework/pull/383)
* `create!`, `update!`, and fill structs accept `T` or `&T` for a `Json<T>` column. [#839](https://github.com/laravel/rust-framework/pull/839)
* Database connections can request a [fresh password](docs/database.md#short-lived-passwords) each time they open, including an Amazon RDS IAM token. `db::in_transaction()` reports whether the default connection has an open transaction. [#1090](https://github.com/laravel/rust-framework/pull/1090), [#994](https://github.com/laravel/rust-framework/pull/994)
* Migrations can use `timestamp_tz`, `timestamps_tz`, and `soft_deletes_tz` for time zone-aware timestamps on PostgreSQL. [#980](https://github.com/laravel/rust-framework/pull/980)
* `Response::error`, `errors::public_message`, and `Response::with_body` let middleware [format JSON errors](docs/errors.md#formatting-json-error-responses) without exposing internal details. Error reporters can opt into backtraces outside debug mode and read `Error::frames()`. [#1102](https://github.com/laravel/rust-framework/pull/1102), [#961](https://github.com/laravel/rust-framework/pull/961)
* `laravel event:list` shows listeners in execution order. `JobProcessed` now carries the error when a job fails, retries, or hits a rate limit. [#582](https://github.com/laravel/rust-framework/pull/582), [#408](https://github.com/laravel/rust-framework/pull/408)
* `assert_see_text`, `assert_dont_see_text`, and `assert_see_text_in_order` check response text while ignoring HTML tags and normalizing whitespace. [#717](https://github.com/laravel/rust-framework/pull/717)
* `Disk::path` returns the filesystem path of a file on a local disk. [#698](https://github.com/laravel/rust-framework/pull/698)
* [S3 disks](docs/filesystem.md#s3-compatible-disks) can share a bucket with separate path prefixes. Set `AWS_PREFIX` or call `S3Disk::prefix` to keep file paths relative to each disk. If you use an `S3Disk` struct literal, add `prefix: String::new()` to keep using the bucket root. [#1125](https://github.com/laravel/rust-framework/pull/1125)
* [Social login](docs/social-login.md#dynamic-client-credentials) can use a different OAuth client and callback URL for each login, such as a client stored in your database. Pass it to `social::provider(..).client(..)` before `redirect()` and `user()`. [#1205](https://github.com/laravel/rust-framework/pull/1205)
* `#[derive(laravel::Enum)]` exposes `VARIANTS` in declaration order. [#439](https://github.com/laravel/rust-framework/pull/439)
* Packages can [register additional service providers](docs/packages.md#registering-additional-providers) without asking applications to register each one. [#976](https://github.com/laravel/rust-framework/pull/976)
* Several [Reverb servers](docs/websockets.md#scaling) can now share their events over Redis. With the `redis` feature, set `REVERB_SCALING_ENABLED=true` on each server, and events, client events, presence members, and terminated users reach the connections of every server. `REVERB_SCALING_CONNECTION` and `REVERB_SCALING_CHANNEL` choose the Redis connection and channel.
* A scaling Reverb server now [answers its HTTP API for the whole cluster](docs/websockets.md#cluster-wide-http-api). Connection counts, channel lists, channel details, presence users, and the `info` of published events cover every server, and count a user who is connected to several servers once. A server that doesn't answer within `REVERB_SCALING_TIMEOUT` (2 seconds by default) is left out rather than failing the request.
* Scaling [Reverb servers](docs/websockets.md#shared-state) now keep their presence members, cache channels, and connection limit together in Redis. A new presence subscriber receives the members on every server, a user who is connected to several servers joins and leaves once, and the members of a server that crashes are removed by the others. A cache channel's latest event reaches a new subscriber on any server for 30 minutes, and `REVERB_APP_MAX_CONNECTIONS` counts the connections of all servers. While a server can't reach Redis it keeps its own state, as before.
* A scaling Reverb server now carries out a request to terminate a user's connections even when it has fallen behind, and answers `503` when it couldn't pass the request to the other servers. The HTTP API no longer waits for subscribers of the scaling channel that aren't live servers, and a server that has to drop a presence member's join or leave closes that channel's connections with code `4200` so they connect again.
* Reverb servers now give out socket IDs that are unique across a cluster, replace a Redis subscription that silently stops answering, and ignore scaling messages of a `type` they don't know, so a cluster can be deployed one server at a time.
* The [Reverb server](docs/websockets.md#monitoring) now logs its connections, subscriptions, published events, and errors under the `laravel::reverb` target, without event data. Set `REVERB_METRICS_ENABLED=true` to serve its metrics in the Prometheus text format on a separate address, which `REVERB_METRICS_HOST` and `REVERB_METRICS_PORT` choose.
* [`console.search`](docs/console.md#searching) runs a query each time the user types and returns the value of the result they pick, such as a user's ID. Commands no longer need to load every record into a `choice` menu. Tests answer it with `expects_search`.

### Changed

* [Transactions](docs/database.md#transactions) on writable SQLite connections now use `BEGIN IMMEDIATE` so competing writers wait before reading data they plan to update. [#1208](https://github.com/laravel/rust-framework/pull/1208)
* `one_of`, `not_one_of`, `contains`, and `doesnt_contain` now take an array in `#[validate]` attributes, including for a single value. You can pass [enum variants](docs/validation.md#enum-and-id-fields) directly. See the [upgrade guide](docs/upgrade.md#unreleased). [#1201](https://github.com/laravel/rust-framework/pull/1201)
* `laravel::str::Ulid` now displays and stores lowercase values. Check the [upgrade guide](docs/upgrade.md#unreleased) before querying existing uppercase keys on case-sensitive databases. The guide also covers models that already use the name `load_where`. [#988](https://github.com/laravel/rust-framework/pull/988), [#1111](https://github.com/laravel/rust-framework/pull/1111)
* `first_or_create` and `update_or_create` now require a lookup condition at compile time. [#1066](https://github.com/laravel/rust-framework/pull/1066)
* `queue:clear` asks for confirmation in production. Pass `--force` in unattended scripts. [#826](https://github.com/laravel/rust-framework/pull/826)
* `Decimal::round` rounds halfway values away from zero. [#386](https://github.com/laravel/rust-framework/pull/386)
* Multipart bodies not read as a Laravel form, such as with Axum's `Multipart`, are now held to `LimitBody` instead of `LimitUploads`.

### Fixed

* On PostgreSQL and SQLite, `cursor_paginate` now uses a row comparison when every ordered column sorts in the same direction, and bounds the first column when sort directions are mixed, so deep pages seek into a composite index instead of scanning every row before the cursor.
* `required_if`, `required_if_accepted`, `required_if_declined`, `prohibited_if_accepted`, and `prohibited_if_declined` now read an unchecked checkbox's `#[serde(default)]` value. For example, `required_if(same_as_shipping, false)` applies when a browser leaves the box out of the form. If Laravel can't decode a parent object, conditional rules ignore its nested fields.
* `load`, `load_missing`, `load_count` and the other aggregate loaders now query each model's own connection when a list holds models from several connections. Before, the whole list read from the first model's connection, so models that shared a key could receive another connection's records. Nested relations in `load_missing` follow the same rule. [#1191](https://github.com/laravel/rust-framework/pull/1191)
* On MySQL and MariaDB, writing a date, time, timestamp, or bytes into a JSON path now stores the same JSON as PostgreSQL and SQLite, such as `"2026-12-14T10:00:00Z"`, instead of a MySQL datetime without its offset or a base64 string. [#1200](https://github.com/laravel/rust-framework/pull/1200)
* Closed several request and WebSocket memory amplification paths: Reverb now discards untrusted `channel_data` on public channels and defers parsing until authorization succeeds; `Precognition-Validate-Only` matches field patterns without compiling a regex; JSON parsing charges non-empty objects and arrays against `LimitBody`'s key budget; multipart uploads enforce per-part header size, part count, and field-name byte limits; validation redirects bound flashed `_old_input` (and oversized `cookie` session payloads skip encryption); `Rule::allowed_keys` and `Rule::required_keys` validate array indexes numerically with a capped unexpected-key list; and validation skips recording per-item presentation maps when there are no decode failures or conflicts.
* When a list exceeds `max_items`, Laravel skips `exists` and `unique` checks for all its items, even when you add the limit with a dotted field name or Precognition selects only the items.
* Validation redirects now use the same transformed input for the form name and old input, so `transform_input` no longer runs twice for the same body when Laravel flashes it.
* Scoped route bindings now reject unrelated models instead of looking up the child without its parent. [#1103](https://github.com/laravel/rust-framework/pull/1103)
* `fresh` and `refresh` read from the write connection so a lagging replica can't return stale data after a write. [#1094](https://github.com/laravel/rust-framework/pull/1094)
* Routes now match by HTTP method, so a static path for one method no longer hides a parameterized route for another. `HEAD` requests can reach the corresponding `GET` route. [#1000](https://github.com/laravel/rust-framework/pull/1000), [#1036](https://github.com/laravel/rust-framework/pull/1036)
* `Inertia::back()` ignores cross-origin referrers. [#1012](https://github.com/laravel/rust-framework/pull/1012)
