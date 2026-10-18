use std::{io::Cursor, sync::Arc};

use base64::{Engine, engine::general_purpose::STANDARD};
use image::{ImageFormat, RgbImage};
use serde_json::{Value, json};

use super::output;
use crate::{
    file_store::{FileStore, LocalFileStore},
    harness::codex::host_workspace::exec_server_on_host,
};

/// A `width` by `height` PNG.
fn png(width: u32, height: u32) -> Vec<u8> {
    let mut encoded = Cursor::new(Vec::new());
    RgbImage::new(width, height)
        .write_to(&mut encoded, ImageFormat::Png)
        .unwrap();
    encoded.into_inner()
}

#[tokio::test]
async fn an_unanswered_view_image_is_answered_as_codex_answers_it() {
    let workspace = tempfile::tempdir().unwrap();
    let workdir = workspace.path().to_str().unwrap();
    let small = png(4, 3);
    std::fs::write(workspace.path().join("small.png"), &small).unwrap();
    std::fs::write(workspace.path().join("large.png"), png(2000, 1500)).unwrap();
    std::fs::write(workspace.path().join("notes.png"), "hello").unwrap();
    let file_store: Arc<dyn FileStore> =
        Arc::new(LocalFileStore::open(workspace.path().join("file-store")).unwrap());
    let (_url, calls, _requests) = exec_server_on_host(file_store.clone()).await;

    let shown = output("small.png", workdir, &calls, &*file_store).await;
    assert_eq!(
        shown,
        json!([{
            "type": "input_image",
            "image_url": format!("data:image/png;base64,{}", STANDARD.encode(&small)),
            "detail": "high",
        }])
    );
    let shown = output("large.png", workdir, &calls, &*file_store).await;
    let url = shown[0]["image_url"].as_str().unwrap();
    let resized = image::load_from_memory(
        &STANDARD
            .decode(url.strip_prefix("data:image/png;base64,").unwrap())
            .unwrap(),
    )
    .unwrap();
    // As Codex 0.163 scaled it.
    assert_eq!((resized.width(), resized.height()), (1823, 1367));
    assert_eq!(
        output("notes.png", workdir, &calls, &*file_store).await,
        Value::from("unable to process image: invalid or unsupported image data")
    );
    assert_eq!(
        output("file-store", workdir, &calls, &*file_store).await,
        Value::from(format!("image path `{workdir}/file-store` is not a file"))
    );
    assert_eq!(
        output("missing.png", workdir, &calls, &*file_store).await,
        Value::from(format!(
            "unable to locate image at `{workdir}/missing.png`: [Errno 2] No such file or \
             directory: '{workdir}/missing.png'"
        ))
    );
}
