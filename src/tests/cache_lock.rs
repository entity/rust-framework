use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Notify;

use crate::Application;
use crate::cache;
use crate::config::Env;

fn app() -> Application {
    Application::configure().replace_env(Env::default()).create()
}

#[tokio::test]
async fn a_dropped_lock_get_releases_its_lock_during_graceful_shutdown() {
    let app = app();
    let entered = Arc::new(Notify::new());

    app.scope(async || {
        let lock = cache::lock("reports", Duration::from_secs(60)).unwrap();
        let entered_in_task = Arc::clone(&entered);
        let holder = crate::task::spawn(async move {
            let _ = lock
                .get(|| async move {
                    entered_in_task.notify_one();
                    std::future::pending::<crate::Result<()>>().await
                })
                .await;
        });

        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("the callback acquired the lock");
        assert!(
            cache::lock("reports", Duration::from_secs(60))
                .unwrap()
                .is_locked()
                .await
                .unwrap()
        );

        app.begin_shutdown();
        holder.abort();
        let _ = holder.await;

        tokio::time::timeout(Duration::from_secs(5), app.background_finished())
            .await
            .expect("graceful shutdown waits for the dropped lock's release task");

        assert!(
            !cache::lock("reports", Duration::from_secs(60))
                .unwrap()
                .is_locked()
                .await
                .unwrap(),
            "the lock was released even though shutdown had already begun"
        );
    })
    .await;
}

#[tokio::test]
async fn a_dropped_block_get_releases_its_lock_during_graceful_shutdown() {
    let app = app();
    let entered = Arc::new(Notify::new());

    app.scope(async || {
        let lock = cache::lock("invoices", Duration::from_secs(60)).unwrap();
        let entered_in_task = Arc::clone(&entered);
        let holder = crate::task::spawn(async move {
            let _ = lock
                .block(Duration::from_secs(5))
                .get(|| async move {
                    entered_in_task.notify_one();
                    std::future::pending::<crate::Result<()>>().await
                })
                .await;
        });

        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("the callback acquired the lock");
        assert!(
            cache::lock("invoices", Duration::from_secs(60))
                .unwrap()
                .is_locked()
                .await
                .unwrap()
        );

        app.begin_shutdown();
        holder.abort();
        let _ = holder.await;

        tokio::time::timeout(Duration::from_secs(5), app.background_finished())
            .await
            .expect("graceful shutdown waits for the dropped lock's release task");

        assert!(
            !cache::lock("invoices", Duration::from_secs(60))
                .unwrap()
                .is_locked()
                .await
                .unwrap(),
            "the blocked lock was released even though shutdown had already begun"
        );
    })
    .await;
}

#[tokio::test]
async fn a_dropped_lock_does_not_spawn_release_after_cut_off() {
    let app = app();
    let entered = Arc::new(Notify::new());

    app.scope(async || {
        let lock = cache::lock("cutoff", Duration::from_secs(60)).unwrap();
        let entered_in_task = Arc::clone(&entered);
        let holder = crate::task::spawn(async move {
            let _ = lock
                .get(|| async move {
                    entered_in_task.notify_one();
                    std::future::pending::<crate::Result<()>>().await
                })
                .await;
        });

        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .expect("the callback acquired the lock");

        app.cut_off_requests();
        holder.abort();
        let _ = holder.await;

        tokio::time::timeout(Duration::from_secs(5), app.background_finished())
            .await
            .expect("no new background work is admitted after cut-off");

        assert!(
            cache::lock("cutoff", Duration::from_secs(60))
                .unwrap()
                .is_locked()
                .await
                .unwrap(),
            "after cut-off, no release task is spawned"
        );
    })
    .await;
}
