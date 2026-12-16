//! The Reverb server's commands that run without the server.

use laravel::Application;
use laravel::cache;
use laravel::config::Env;
use laravel::testing::MakesConsoleRequests;
use serde_json::Value;

fn app(store: &'static str) -> Application {
    Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| config.cache.default = store.into())
        .create()
}

#[tokio::test]
async fn restart_leaves_a_request_in_the_cache_for_the_servers_that_dont_scale() -> laravel::Result<()> {
    let app = app("memory");

    app.command("reverb:restart --spread=30")
        .await
        .assert_successful()
        .assert_error_output_contains("only reaches this process")
        .assert_error_output_contains("Restart signal sent.");

    app.scope(async || {
        let first = cache::get::<Value>("laravel:reverb:restart").await?.expect("a request");
        assert_eq!(first["spread"], 30);
        assert!(first["at"].as_u64().is_some_and(|at| at > 0), "{first}");

        // Each request tells itself from the one before...
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        app.command("reverb:restart").await.assert_successful();
        let second = cache::get::<Value>("laravel:reverb:restart").await?.expect("a request");
        assert_eq!(second["spread"], 0);
        assert_ne!(first["at"], second["at"]);

        Ok(())
    })
    .await
}

#[tokio::test]
async fn restart_needs_a_cache_store_that_keeps_the_request() {
    let app = app("discard");

    app.command("reverb:restart")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("the default cache store `discard` keeps nothing");
    app.command("reverb:restart --spread=86400").await.assert_exit_code(2);
}
