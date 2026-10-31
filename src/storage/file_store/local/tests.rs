use std::fs;

use super::{super::FileStore, LocalFileStore};
use crate::testing;

#[tokio::test]
async fn a_put_file_is_fetched_whole_listed_under_its_prefix_and_gone_once_deleted() {
    let scratch = testing::scratch();
    let store = LocalFileStore::open(scratch.path().join("store"));
    let file = scratch.path().join("file");
    fs::write(&file, "hi").unwrap();

    for key in [
        "workspaces/1/disk",
        "workspaces/1/saves/ram",
        "workspaces/2/disk",
    ] {
        store.put(key, &file).await.unwrap();
    }
    let fetched = scratch.path().join("fetched");
    store
        .fetch("workspaces/1/saves/ram", &fetched)
        .await
        .unwrap();
    let listed = store.list("workspaces/1").await.unwrap();
    let contained = store.contains("workspaces/1/disk").await.unwrap();
    store.delete("workspaces/1/disk").await.unwrap();
    let still_contained = store.contains("workspaces/1/disk").await.unwrap();
    let left = store.list("workspaces/1").await.unwrap();

    assert_eq!(fs::read_to_string(&fetched).unwrap(), "hi");
    assert_eq!(listed, ["workspaces/1/disk", "workspaces/1/saves/ram"]);
    assert_eq!((contained, still_contained), (true, false));
    assert_eq!(left, ["workspaces/1/saves/ram"]);
}
