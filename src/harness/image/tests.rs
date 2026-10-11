use std::io::Cursor;

use bytes::Bytes;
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

/// The bytes an image's reference stands for, as the store holds them.
async fn bytes(store: &LocalFileStore, image: &Image) -> Vec<u8> {
    let (mime, key) = image
        .url
        .strip_prefix(SCHEME)
        .unwrap()
        .split_once(';')
        .unwrap();
    assert_eq!(mime, image.mime);
    let key = ObjectKey::new(key).unwrap();
    store.get_bytes(&key).await.unwrap().to_vec()
}

/// The dimensions of the image a reference stands for.
async fn dimensions(store: &LocalFileStore, image: &Image) -> (u32, u32) {
    let image = image::load_from_memory(&bytes(store, image).await).unwrap();
    (image.width(), image.height())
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
    assert!(image.url.starts_with("haas-file:image/png;files/"));
    assert_eq!(bytes(&store, &image).await, png);
}

#[tokio::test]
async fn a_jpeg_stays_a_jpeg() {
    let (_directory, store) = stored(encoded(8, 8, ImageFormat::Jpeg)).await;
    let image = Image::read(&store, "files/image", PromptImageMode::HIGH_DETAIL)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(image.mime, "image/jpeg");
    assert!(image.url.starts_with("haas-file:image/jpeg;files/"));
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

    assert_eq!(dimensions(&store, &high).await, (2048, 512));
    assert_eq!(dimensions(&store, &original).await, (4096, 1024));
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
