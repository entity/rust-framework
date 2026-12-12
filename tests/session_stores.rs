use laravel::Application;
use laravel::config::Env;
use laravel::config::session::Driver;
use laravel::crypt::{Cipher, Encrypter};
use laravel::http::Request;
use laravel::testing::MakesHttpRequests;
use rstest::rstest;
use serde_json::json;
use tokio::sync::Notify;

use crate::support::TempDir;

/// Holds `/slow` requests after they've read the session, until the test releases them.
#[derive(Default)]
struct Gate {
    started: Notify,
    release: Notify,
}

fn application(driver: Driver, sessions: &TempDir) -> Application {
    let sessions = sessions.to_path_buf();

    Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.app.key = Some(Encrypter::generate_key(Cipher::Aes256Cbc));
            config.session.driver = driver;
            config.session.files = sessions;
        })
        .with_services(|app| {
            app.instance(Gate::default());
        })
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.post("/login", |request: Request| async move {
                    let session = request.session()?;
                    session.put("user", 7);
                    session.regenerate()?;
                    Ok::<_, laravel::Error>(session.id())
                });
                route.get("/show", |request: Request| async move {
                    Ok::<_, laravel::Error>(laravel::http::Json(
                        json!({ "user": request.session()?.get::<u64>("user") }),
                    ))
                });
                route.get("/slow", |request: Request| async move {
                    let gate = laravel::resolve::<Gate>().await?;
                    gate.started.notify_one();
                    gate.release.notified().await;
                    Ok::<_, laravel::Error>(request.session()?.id())
                });
                route.get("/id", |request: Request| async move {
                    Ok::<_, laravel::Error>(request.session()?.id())
                });
                route.post(
                    "/logout",
                    |request: Request| async move { request.session()?.invalidate() },
                );
            });
        })
        .create()
}

#[rstest]
#[case::file(Driver::File)]
#[case::memory(Driver::Memory)]
#[tokio::test]
async fn a_request_in_flight_during_logout_does_not_store_the_session_again(#[case] driver: Driver) {
    let sessions = TempDir::new("session-stores");
    let app = application(driver, &sessions);
    let login = app.post("/login").await;
    app.get("/show")
        .with_cookies_from(&login)
        .await
        .assert_json(json!({ "user": 7 }));

    let gate = app.resolve::<Gate>().await;
    let (slow, ()) = tokio::join!(app.get("/slow").with_cookies_from(&login), async {
        gate.started.notified().await;
        app.post("/logout").with_cookies_from(&login).await.assert_ok();
        gate.release.notify_one();
    });

    assert_eq!(slow.text(), login.text());
    app.get("/show")
        .with_cookies_from(&slow)
        .await
        .assert_json(json!({ "user": null }));
}

#[rstest]
#[case::file(Driver::File)]
#[case::memory(Driver::Memory)]
#[tokio::test]
async fn a_session_id_the_store_does_not_hold_is_replaced(#[case] driver: Driver) {
    let sessions = TempDir::new("session-stores");
    let app = application(driver, &sessions);

    let chosen = "a".repeat(40);
    assert_ne!(app.get("/id").cookie("laravel_session", &chosen).await.text(), chosen);

    let guest = app.get("/id").await;
    app.post("/login").with_cookies_from(&guest).await.assert_ok();
    assert_ne!(app.get("/id").with_cookies_from(&guest).await.text(), guest.text());
}
