use std::fs;
use std::sync::Arc;

use axum::Router;
use axum::http::StatusCode;
use reqwest::Client;
use serde_json::Value;
use tokio::net::TcpListener;

use super::{UploadId, router};
use crate::FileStore;
use crate::local::LocalFileStore;

#[tokio::test]
async fn an_upload_stores_the_exact_request_body_until_deleted_by_id() {
    let scratch = testing::scratch();
    let store = Arc::new(LocalFileStore::open(scratch.path().join("store")));
    let app = Router::new().nest("/uploads", router(Arc::clone(&store)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/uploads", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let client = Client::new();
    let mut body = vec![0xff; 2 * 1024 * 1024];
    body.push(0);
    let response = client.post(&url).body(body.clone()).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let response: Value = response.json().await.unwrap();
    let id = response["upload"].as_str().unwrap();
    let upload: UploadId = serde_json::from_value(response["upload"].clone()).unwrap();
    let fetched = scratch.path().join("fetched");
    upload.fetch(&*store, &fetched).await.unwrap();
    assert_eq!(fs::read(fetched).unwrap(), body);

    let invalid = client.delete(format!("{url}/bad-id")).send().await.unwrap();
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    let response = client.delete(format!("{url}/{id}")).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert!(!store.contains(&upload.key()).await.unwrap());
    server.abort();
}

#[tokio::test]
async fn an_upload_nobody_made_does_not_exist() {
    let scratch = testing::scratch();
    let store = LocalFileStore::open(scratch.path().join("store"));
    let upload: UploadId =
        serde_json::from_str(r#""6955c45d-b19d-4b7c-93a7-f4f044cf60c5""#).unwrap();

    assert!(!upload.exists(&store).await.unwrap());
}
