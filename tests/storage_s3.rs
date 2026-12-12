//! Run against a disposable S3-compatible server with `LARAVEL_TEST_S3_ENDPOINT` set.

use std::time::Duration;

use aws_sdk_s3::{
    Client,
    config::{BehaviorVersion, Credentials, Region},
};
use aws_smithy_http_client::tls::{Provider, rustls_provider::CryptoMode};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use laravel::config::filesystems::{Filesystems, LaravelCloudDisk, S3Credentials, S3Disk};
use laravel::storage::StorageManager;

#[tokio::test]
#[ignore = "requires a disposable S3 server with storage-test / storage-test-secret credentials"]
async fn s3_and_laravel_cloud_buckets_stream_transfer_paginate_and_sign_without_acls() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let endpoint =
        std::env::var("LARAVEL_TEST_S3_ENDPOINT").expect("set LARAVEL_TEST_S3_ENDPOINT to a disposable server");
    let client = Client::from_conf(
        aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .http_client(
                aws_smithy_http_client::Builder::new()
                    .tls_provider(Provider::Rustls(CryptoMode::AwsLc))
                    .build_https(),
            )
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new(
                "storage-test",
                "storage-test-secret",
                None,
                None,
                "test",
            ))
            .endpoint_url(&endpoint)
            .force_path_style(true)
            .build(),
    );
    // The Laravel Cloud driver signs its own requests, so the server checks its signatures too...
    for laravel_cloud in [false, true] {
        let prefix = format!("laravel-{}", ulid::Ulid::generate().to_string().to_lowercase());
        let buckets = [format!("{prefix}-a"), format!("{prefix}-b")];
        for bucket in &buckets {
            client.create_bucket().bucket(bucket).send().await.unwrap();
        }
        let mut config = Filesystems::default();
        for (name, bucket) in ["a", "b"].into_iter().zip(&buckets) {
            if laravel_cloud {
                let mut disk = LaravelCloudDisk::new(bucket, &endpoint, "storage-test", "storage-test-secret");
                disk.region = "us-east-1".into();
                config.add_disk(name, disk);
            } else {
                let mut disk = S3Disk::new(bucket, "us-east-1");
                disk.endpoint = Some(endpoint.clone());
                disk.path_style = true;
                disk.credentials = Some(S3Credentials {
                    access_key: "storage-test".into(),
                    secret_key: "storage-test-secret".into(),
                    session_token: None,
                });
                config.add_disk(name, disk);
            }
        }
        let root = tempfile::tempdir().unwrap();
        let manager = StorageManager::new(&config, root.path());
        let source = manager.disk("a").unwrap();
        let destination = manager.disk("b").unwrap();
        assert!(!source.exists("missing").await.unwrap());
        assert!(
            source
                .get("missing")
                .await
                .unwrap_err()
                .is::<laravel::storage::NotFound>()
        );
        source.put("hello.txt", "hello").await.unwrap();
        assert_eq!(
            source.mime_type("hello.txt").await.unwrap().as_deref(),
            Some("text/plain")
        );

        let chunks = [
            Bytes::from(vec![b'a'; 8 * 1024 * 1024]),
            Bytes::from_static(b"distinct tail"),
        ];
        source
            .write_stream(
                "nested/a + résumé.bin",
                stream::iter(chunks.clone().into_iter().map(Ok::<_, std::io::Error>)),
            )
            .await
            .unwrap();
        assert_eq!(
            source.size("nested/a + résumé.bin").await.unwrap(),
            8 * 1024 * 1024 + 13
        );
        source
            .copy_to_disk_as(&destination, "nested/a + résumé.bin", "copied.bin")
            .await
            .unwrap();
        assert!(source.exists("nested/a + résumé.bin").await.unwrap());
        let copied = destination.get_with_limit("copied.bin", 9 * 1024 * 1024).await.unwrap();
        assert_eq!(&copied[..8 * 1024 * 1024], chunks[0].as_ref());
        assert_eq!(&copied[8 * 1024 * 1024..], b"distinct tail");
        let disk = destination.clone();
        let app = laravel::Application::configure()
            .replace_env(laravel::config::Env::default())
            .with_routing(move |routing, _| {
                routing.api(move |route| {
                    route.get("/file", move || {
                        let disk = disk.clone();
                        async move { disk.response("copied.bin") }
                    });
                });
            })
            .create();
        use laravel::testing::MakesHttpRequests;
        let response = app.get("/api/file").header("range", "bytes=8388608-").await;
        response
            .assert_status(206)
            .assert_header("content-range", "bytes 8388608-8388620/8388621");
        assert_eq!(response.text(), "distinct tail");
        source
            .move_to_disk_as(&destination, "nested/a + résumé.bin", "moved.bin")
            .await
            .unwrap();
        assert!(!source.exists("nested/a + résumé.bin").await.unwrap());
        assert_eq!(
            destination.get_with_limit("moved.bin", 9 * 1024 * 1024).await.unwrap(),
            copied
        );

        let upload = source
            .temporary_upload_url_with_type("direct.txt", Duration::from_secs(60), "text/plain")
            .await
            .unwrap();
        let rejected = reqwest::Client::new()
            .put(&upload.url)
            .header("content-type", "text/html")
            .body("wrong type")
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), 403);
        reqwest::Client::new()
            .put(upload.url)
            .headers(upload.headers)
            .body("direct upload")
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let download = source
            .download("direct.txt")
            .unwrap()
            .name("Q1 & Q2.csv")
            .content_type("text/csv")
            .temporary_url(Duration::from_secs(60))
            .await
            .unwrap();
        let response = reqwest::get(download).await.unwrap().error_for_status().unwrap();
        assert_eq!(response.headers()["content-type"], "text/csv");
        assert_eq!(
            response.headers()["content-disposition"],
            "attachment; filename=\"Q1 & Q2.csv\""
        );
        assert_eq!(response.text().await.unwrap(), "direct upload");

        stream::iter(0..1003)
            .map(|index| {
                let source = source.clone();
                async move {
                    source.put(&format!("pages/{index:04}"), "x").await.unwrap();
                }
            })
            .buffer_unordered(16)
            .collect::<Vec<_>>()
            .await;
        let mut paths: Vec<String> = source.all_files("pages").try_collect().await.unwrap();
        paths.sort();
        assert_eq!(paths.len(), 1003);
        assert_eq!(paths.first().unwrap(), "pages/0000");
        assert_eq!(paths.last().unwrap(), "pages/1002");

        let failed = stream::iter([
            Ok(Bytes::from(vec![b'z'; 8 * 1024 * 1024])),
            Err(std::io::Error::other("source failed")),
        ]);
        assert!(source.write_stream("interrupted", failed).await.is_err());
        assert!(!source.exists("interrupted").await.unwrap());
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if client
                    .list_multipart_uploads()
                    .bucket(&buckets[0])
                    .send()
                    .await
                    .unwrap()
                    .uploads()
                    .is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("failed multipart upload should be aborted");

        for disk in [&source, &destination] {
            let files: Vec<String> = disk.all_files("").try_collect().await.unwrap();
            for path in files {
                disk.delete(&path).await.unwrap();
            }
        }
        for bucket in &buckets {
            client.delete_bucket().bucket(bucket).send().await.unwrap();
        }
    }
}

#[tokio::test]
async fn aws_urls_follow_the_bucket_addressing_style() {
    let mut config = Filesystems::default();
    config.add_disk("virtual", S3Disk::new("reports", "eu-west-1"));
    let mut path_style = S3Disk::new("my.reports", "eu-west-1");
    path_style.path_style = true;
    config.add_disk("path", path_style);
    let root = tempfile::tempdir().unwrap();
    let manager = StorageManager::new(&config, root.path());

    assert_eq!(
        manager.disk("virtual").unwrap().url("a b.pdf").await.unwrap(),
        "https://reports.s3.eu-west-1.amazonaws.com/a%20b.pdf"
    );
    assert_eq!(
        manager.disk("path").unwrap().url("a b.pdf").await.unwrap(),
        "https://s3.eu-west-1.amazonaws.com/my.reports/a%20b.pdf"
    );
}

#[tokio::test]
async fn backend_errors_name_the_operation_and_the_object() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut disk = S3Disk::new("reports", "us-east-1");
    disk.endpoint = Some("http://127.0.0.1:9".into());
    disk.path_style = true;
    disk.credentials = Some(S3Credentials {
        access_key: "storage-test".into(),
        secret_key: "storage-test-secret".into(),
        session_token: None,
    });
    let mut config = Filesystems::default();
    config.add_disk("unreachable", disk);
    config.add_disk(
        "unreachable-cloud",
        LaravelCloudDisk::new("reports", "http://127.0.0.1:9", "storage-test", "storage-test-secret"),
    );
    let root = tempfile::tempdir().unwrap();
    let manager = StorageManager::new(&config, root.path());

    for (name, scheme) in [("unreachable", "s3"), ("unreachable-cloud", "laravel-cloud")] {
        let disk = manager.disk(name).unwrap();
        let errors = [
            ("write", disk.put("q3/summary.txt", "x").await.unwrap_err()),
            ("read", disk.get("q3/summary.txt").await.unwrap_err()),
        ];

        for (operation, error) in errors {
            let message = format!("{error:#}");
            assert!(
                message.starts_with(&format!("can't {operation} `{scheme}://reports/q3/summary.txt`: ")),
                "{message}"
            );
        }
    }
}
