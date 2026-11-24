use std::fs;
use std::os::unix::fs::MetadataExt;

use super::super::FileStore;
use super::LocalFileStore;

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

#[tokio::test]
async fn a_copied_file_is_the_same_file_under_both_keys() {
    let scratch = testing::scratch();
    let store = LocalFileStore::open(scratch.path().join("store"));
    let file = scratch.path().join("file");
    fs::write(&file, "hi").unwrap();
    store.put("workspaces/1/disk", &file).await.unwrap();

    store
        .copy("workspaces/1/disk", "workspaces/2/disk")
        .await
        .unwrap();

    let original = fs::metadata(store.path("workspaces/1/disk")).unwrap();
    let copy = fs::metadata(store.path("workspaces/2/disk")).unwrap();
    assert_eq!(copy.ino(), original.ino());
}
