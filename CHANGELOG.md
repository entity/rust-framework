# Laravel Rust Changelog

## [Unreleased](https://github.com/laravel/rust-framework/compare/v0.3.0...0.x)

### Relationship queries

You can now [filter an eager load](docs/model-relationships.md#constraining-eager-loads) and decide whether to keep users who have no matching posts. [#1111](https://github.com/laravel/rust-framework/pull/1111)

| Method | Which users appear? | Which posts load? |
| --- | --- | --- |
| `with_where(User::posts, published)` | All users | Published posts only |
| `with_required(User::posts)` | Users with at least one post | All their posts |
| `with_required_where(User::posts, published)` | Users with at least one published post | Published posts only |

Pass the same condition to `with_count_where` to count matching posts without loading them. If you already have a user or a list of users, `load_where` loads only matching posts.

### Added

* [Laravel Precognition](docs/validation.md#precognition) lets Inertia validate fields as users fill out a form. Call `precognitive()` on a route or group to check the rules on `Valid<T>` without running the handler. [#1127](https://github.com/laravel/rust-framework/pull/1127)
* [Optional filters](docs/queries.md#combining-conditions) skip missing values with `eq_if_some` and `contains_if_some`. `db::any_present` joins conditions with `or` and skips the group when none apply.
* The [query builder](docs/queries.md#retrieving-rows) now returns a `404` for missing rows when you use `first_or_fail` or `find_or_fail`.
* [`request.bound()`](docs/routing.md#records-in-route-parameters) and [validation rules](docs/validation.md#authorizing-with-a-policy) can infer the route parameter from the model's name in snake case, such as `{blog_post}` for `BlogPost`. You may still name the parameter explicitly.
* [Form inputs](docs/validation.md#adding-rules-from-the-request) can combine `rules = Self::rules` with `anyone`, `authenticated`, or a policy.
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
* `#[derive(laravel::Enum)]` exposes `VARIANTS` in declaration order. [#439](https://github.com/laravel/rust-framework/pull/439)
* Packages can [register additional service providers](docs/packages.md#registering-additional-providers) without asking applications to register each one. [#976](https://github.com/laravel/rust-framework/pull/976)
* [Reverb middleware](docs/websockets.md#middleware) runs in front of the `reverb:start` server. Register it with `with_reverb(|reverb, _| { reverb.middleware(...); })`. It takes the same `#[middleware]` functions as `with_middleware` and runs before the WebSocket upgrade and the HTTP API. [#1163](https://github.com/laravel/rust-framework/pull/1163)

### Changed

* `laravel::str::Ulid` now displays and stores lowercase values. Check the [upgrade guide](docs/upgrade.md#unreleased) before querying existing uppercase keys on case-sensitive databases. The guide also covers models that already use the name `load_where`. [#988](https://github.com/laravel/rust-framework/pull/988), [#1111](https://github.com/laravel/rust-framework/pull/1111)
* `first_or_create` and `update_or_create` now require a lookup condition at compile time. [#1066](https://github.com/laravel/rust-framework/pull/1066)
* `queue:clear` asks for confirmation in production. Pass `--force` in unattended scripts. [#826](https://github.com/laravel/rust-framework/pull/826)
* `Decimal::round` rounds halfway values away from zero. [#386](https://github.com/laravel/rust-framework/pull/386)

### Fixed

* Scoped route bindings now reject unrelated models instead of looking up the child without its parent. [#1103](https://github.com/laravel/rust-framework/pull/1103)
* `fresh` and `refresh` read from the write connection so a lagging replica can't return stale data after a write. [#1094](https://github.com/laravel/rust-framework/pull/1094)
* Routes now match by HTTP method, so a static path for one method no longer hides a parameterized route for another. `HEAD` requests can reach the corresponding `GET` route. [#1000](https://github.com/laravel/rust-framework/pull/1000), [#1036](https://github.com/laravel/rust-framework/pull/1036)
* `Inertia::back()` ignores cross-origin referrers. [#1012](https://github.com/laravel/rust-framework/pull/1012)
