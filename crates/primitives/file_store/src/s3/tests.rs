use std::fs;

use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::{Client, Config};
use axum::Router;
use axum::error_handling::HandleError;
use axum::http::StatusCode;
use s3s::auth::SimpleAuth;
use s3s::service::S3ServiceBuilder;
use s3s_fs::FileSystem;
use tokio::net::TcpListener;

use super::{PART_SIZE, S3FileStore};
use crate::FileStore;

#[tokio::test]
async fn s3_stores_lists_and_retrieves_workspace_files_and_state() {
    let scratch = testing::scratch();
    fs::create_dir(scratch.path().join("haas-image")).unwrap();
    let mut server = S3ServiceBuilder::new(FileSystem::new(scratch.path()).unwrap());
    server.set_auth(SimpleAuth::from_single("test", "test"));
    let service = HandleError::new(server.build(), |_| async {
        StatusCode::INTERNAL_SERVER_ERROR
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .endpoint_url(format!("http://{}", listener.local_addr().unwrap()))
        .force_path_style(true)
        .credentials_provider(Credentials::new("test", "test", None, None, "test"))
        .build();
    let app = Router::new().fallback_service(service);
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let store = S3FileStore::open(Client::from_conf(config), "haas-image", "checkpoints");

    let file = scratch.path().join("file");
    let fetched = scratch.path().join("fetched");
    let mut contents = vec![0; PART_SIZE as usize];
    contents.push(42);
    fs::write(&file, &contents).unwrap();
    let original = "workspaces/10/base disk";
    let copy = "workspaces/1/saves/disk";
    let state = "workspaces/1/config";
    store.put(original, &file).await.unwrap();
    assert!(store.contains(original).await.unwrap());
    store.copy(original, copy).await.unwrap();
    store
        .put_object("workspaces/10/config", &("ready", 42))
        .await
        .unwrap();
    store.copy("workspaces/10/config", state).await.unwrap();
    assert_eq!(store.list("workspaces/1").await.unwrap(), [state, copy]);

    store.delete(original).await.unwrap();
    assert!(!store.contains(original).await.unwrap());
    store.fetch(copy, &fetched).await.unwrap();
    assert_eq!(fs::read(fetched).unwrap(), contents);
    let config: (String, u32) = store.fetch_object(state).await.unwrap();
    assert_eq!(config, ("ready".to_owned(), 42));

    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
}
