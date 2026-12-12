use crate::support::on_each_database;
use laravel::config::database::ConnectionConfig;
use laravel::db::{self, col, values};
use laravel::testing::prelude::*;

fn app(connection: ConnectionConfig) -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_config(move |config, _| {
            config.database.default = "app".into();
            config.database.add_connection("app", connection);
        })
        .create()
}

async fn orders() -> laravel::Result<()> {
    let connection = db::default_connection()?;
    connection.schema().drop_if_exists("orders").await?;
    connection
        .schema()
        .create("orders", |table| {
            table.id();
            table.string("status");
            table.big_integer("customer_id").nullable();
        })
        .await?;
    db::query!(
        "INSERT INTO orders (status, customer_id) VALUES
         ('paid', 1), ('paid', 1), ('open', 2), ('paid', NULL), ('cancelled', 2)"
    )
    .insert()
    .await?;

    Ok(())
}

async fn a_locked_aggregate_keeps_the_lock_on_derived_queries(app: Application) -> laravel::Result<()> {
    app.scope(async || {
        orders().await?;
        let driver = db::default_connection()?.driver();

        db::transaction(async |_| {
            let first_two = db::table("orders")
                .order_by("id")
                .limit(2)
                .lock_for_update()
                .count()
                .await?;
            assert_eq!(first_two, 2);

            if driver != db::Driver::Sqlite {
                let other = db::default_connection()?.outside_transaction();
                assert!(
                    other
                        .table("orders")
                        .filter(col("id").eq(1))
                        .lock_for_update()
                        .no_wait()
                        .count()
                        .await
                        .is_err(),
                    "row 1 should be locked by the limited count"
                );
                assert_eq!(
                    other
                        .table("orders")
                        .filter(col("id").eq(3))
                        .lock_for_update()
                        .no_wait()
                        .count()
                        .await?,
                    1,
                    "row 3 was past the limit and shouldn't be locked"
                );
            }
            Ok(())
        })
        .await?;

        let grouped = || db::table("orders").group_by(["status"]).lock_for_update();
        let distinct = || db::table("orders").select(["customer_id"]).distinct().shared_lock();
        let having = || {
            db::table("orders")
                .select([col("customer_id").sum().alias("total")])
                .having(col("customer_id").sum().gt(1))
                .lock_for_update()
        };

        if driver == db::Driver::Postgres {
            // PostgreSQL rejects row locks with group_by, distinct, and having, just as on `get`...
            assert!(grouped().count().await.is_err());
            assert!(distinct().count().await.is_err());
            assert!(having().count().await.is_err());
        } else {
            for (label, query, expected) in [
                ("grouped count should hold its row lock", grouped(), 3),
                ("distinct count should hold its shared lock", distinct(), 3),
                ("having count should hold its row lock", having(), 1),
            ] {
                db::transaction(async |_| {
                    assert_eq!(query.count().await?, expected);
                    if driver != db::Driver::Sqlite {
                        let other = db::default_connection()?.outside_transaction();
                        assert!(
                            other
                                .table("orders")
                                .filter(col("id").eq(1))
                                .lock_for_update()
                                .no_wait()
                                .count()
                                .await
                                .is_err(),
                            "{label}"
                        );
                    }
                    Ok(())
                })
                .await?;
            }
        }

        let union = db::union([
            db::table("orders").filter(col("status").eq("paid")),
            db::table("orders").filter(col("status").eq("open")),
        ])
        .lock_for_update();
        let error = union.count().await.expect_err("a union can't lock rows");
        assert!(error.to_string().contains("can't lock rows"), "{error}");

        Ok(())
    })
    .await
}

/// PostgreSQL and SQLite let an upsert's update read the table through its alias. MySQL has no
/// alias on an insert's table.
async fn upserts_read_the_tables_alias(app: Application) -> laravel::Result<()> {
    app.scope(async || {
        let connection = db::default_connection()?;
        connection.schema().drop_if_exists("page_views").await?;
        connection
            .schema()
            .create("page_views", |table| {
                table.string("path").primary();
                table.integer("views");
            })
            .await?;
        let record = |views: i64| {
            db::table("page_views as pv").upsert(
                [
                    values! { path: "/", views: views },
                    values! { path: "/about", views: views },
                ],
                ["path"],
                values! { views: col("pv.views") + db::excluded("views") },
            )
        };
        let inserted = record(2).await;
        if matches!(connection.driver(), db::Driver::MySql | db::Driver::MariaDb) {
            assert!(inserted.is_err(), "MySQL has no alias on an insert's table");
            return Ok(());
        }
        inserted?;
        record(3).await?;
        let views: Vec<(String, i64)> = db::table("page_views")
            .select(["path", "views"])
            .order_by("path")
            .get()
            .await?;
        assert_eq!(views, [("/".to_owned(), 5), ("/about".to_owned(), 5)]);

        Ok(())
    })
    .await
}

/// PostgreSQL rejects a lock beside an aggregate, so a locked aggregate reads its rows from a
/// locked derived table: the lock holds the rows it reads until the transaction ends, without
/// letting a prior `select` change what the aggregate computes.
async fn a_locked_aggregate_locks_the_rows_it_reads(app: Application) -> laravel::Result<()> {
    use std::sync::{Arc, Mutex};

    app.scope(async || {
        orders().await?;
        let driver = db::default_connection()?.driver();
        let statements = Arc::new(Mutex::new(Vec::new()));
        db::listen({
            let statements = Arc::clone(&statements);
            move |query| statements.lock().unwrap().push(query.sql.clone())
        });

        let paid = || db::table("orders").filter(col("status").eq("paid"));
        let check_exclusive_lock = || async move {
            if driver != db::Driver::Sqlite {
                let other = db::default_connection()?.outside_transaction();
                let taken = other
                    .table("orders")
                    .filter(col("status").eq("paid"))
                    .lock_for_update()
                    .no_wait()
                    .count()
                    .await;
                assert!(taken.is_err(), "the locked rows can't be locked again: {taken:?}");
            }
            laravel::Result::Ok(())
        };

        db::transaction(async |_| {
            assert_eq!(paid().lock_for_update().count().await?, 3);
            check_exclusive_lock().await
        })
        .await?;

        db::transaction(async |_| {
            assert_eq!(paid().lock_for_update().max::<i64>("customer_id").await?, Some(1));
            check_exclusive_lock().await
        })
        .await?;

        db::transaction(async |_| {
            assert_eq!(paid().shared_lock().sum::<i64>("customer_id").await?, Some(2));
            if driver != db::Driver::Sqlite {
                let other = db::default_connection()?.outside_transaction();
                assert_eq!(
                    other
                        .table("orders")
                        .filter(col("status").eq("paid"))
                        .shared_lock()
                        .no_wait()
                        .count()
                        .await?,
                    3,
                    "a shared lock should still allow another shared lock"
                );
                let taken = other
                    .table("orders")
                    .filter(col("status").eq("paid"))
                    .lock_for_update()
                    .no_wait()
                    .count()
                    .await;
                assert!(
                    taken.is_err(),
                    "a shared lock should block an exclusive lock: {taken:?}"
                );
            }
            Ok(())
        })
        .await?;

        // Prior `select` projections don't change what a plain locked aggregate reads...
        db::transaction(async |_| {
            assert_eq!(
                paid()
                    .select(["id"])
                    .lock_for_update()
                    .max::<i64>("customer_id")
                    .await?,
                Some(1)
            );
            assert_eq!(
                paid()
                    .select(["id as customer_id"])
                    .lock_for_update()
                    .max::<i64>("customer_id")
                    .await?,
                Some(1)
            );
            assert_eq!(
                paid()
                    .select([col("customer_id").sum().alias("total")])
                    .lock_for_update()
                    .count()
                    .await?,
                3
            );
            Ok(())
        })
        .await?;

        let statements = statements.lock().unwrap().clone();
        let aggregates: Vec<&String> = statements.iter().filter(|sql| sql.contains("aggregate")).collect();
        let expected = if driver == db::Driver::Sqlite { 6 } else { 7 };
        assert_eq!(aggregates.len(), expected, "{statements:#?}");
        let locks =
            |sql: &str| sql.contains("for update") || sql.contains("for share") || sql.contains("lock in share mode");
        for sql in aggregates {
            assert_eq!(locks(sql), driver != db::Driver::Sqlite, "{sql}");
            assert_eq!(sql.contains("aggregate_table"), driver != db::Driver::Sqlite, "{sql}");
        }
        Ok(())
    })
    .await
}

on_each_database! {
    a_locked_aggregate_keeps_the_lock_on_derived_queries => "laravel_writes_locked_aggregate",
    upserts_read_the_tables_alias => "laravel_writes_upsert_alias",
    a_locked_aggregate_locks_the_rows_it_reads => "laravel_writes_locked_aggregate_rows",
}
