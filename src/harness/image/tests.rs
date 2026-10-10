use std::io::Cursor;

use bytes::Bytes;
use codex_utils_image::load_data_url_for_prompt_uncached;
use image::{ImageBuffer, ImageFormat, Rgb};
use tempfile::TempDir;

use super::*;
use crate::file_store::LocalFileStore;

fn encoded(width: u32, height: u32, format: ImageFormat) -> Vec<u8> {
    let image = ImageBuffer::from_fn(width, height, |x, y| Rgb([x as u8, y as u8, 128]));
    let mut bytes = Vec::new();
    image
        .write_to(&mut Cursor::new(&mut bytes), format)
        .unwrap();
    bytes
}

async fn stored(bytes: Vec<u8>) -> (TempDir, LocalFileStore) {
    let directory = TempDir::new().unwrap();
    let store = LocalFileStore::open(directory.path()).unwrap();
    store
        .put_bytes(&ObjectKey::new("files/image").unwrap(), Bytes::from(bytes))
        .await
        .unwrap();
    (directory, store)
}

/// The dimensions of the image a data URL holds.
fn dimensions(url: &str) -> (u32, u32) {
    let image = load_data_url_for_prompt_uncached(url, PromptImageMode::Original).unwrap();
    (image.width, image.height)
}

#[tokio::test]
async fn an_image_within_its_limits_keeps_its_bytes() {
    let png = encoded(4, 3, ImageFormat::Png);
    let (_directory, store) = stored(png.clone()).await;
    let image = Image::read(&store, "files/image", PromptImageMode::HIGH_DETAIL)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(image.mime, "image/png");
    let original = codex_utils_image::data_url_from_bytes("image/png", &png);
    assert_eq!(image.url, original);
}

#[tokio::test]
async fn a_jpeg_stays_a_jpeg() {
    let (_directory, store) = stored(encoded(8, 8, ImageFormat::Jpeg)).await;
    let image = Image::read(&store, "files/image", PromptImageMode::HIGH_DETAIL)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(image.mime, "image/jpeg");
    assert!(image.url.starts_with("data:image/jpeg;base64,"));
}

#[tokio::test]
async fn an_oversized_image_is_downscaled_to_its_limits() {
    let (_directory, store) = stored(encoded(4096, 1024, ImageFormat::Png)).await;
    let high = Image::read(&store, "files/image", PromptImageMode::HIGH_DETAIL)
        .await
        .unwrap()
        .unwrap();
    let original = Image::read(&store, "files/image", PromptImageMode::ORIGINAL_DETAIL)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(dimensions(&high.url), (2048, 512));
    assert_eq!(dimensions(&original.url), (4096, 1024));
}

#[tokio::test]
async fn a_file_that_is_not_an_image_is_the_models_error() {
    let (_directory, store) = stored(b"not an image".to_vec()).await;
    let read = Image::read(&store, "files/image", PromptImageMode::HIGH_DETAIL).await;

    assert_eq!(read.unwrap().unwrap_err(), INVALID);
}

#[tokio::test]
async fn a_missing_object_fails() {
    let (_directory, store) = stored(Vec::new()).await;
    let read = Image::read(&store, "files/missing", PromptImageMode::HIGH_DETAIL).await;

    assert!(read.is_err());
}
