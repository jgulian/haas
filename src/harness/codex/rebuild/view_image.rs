//! Finishing a `view_image` call that a rebuild found unanswered. The call only reads, so reading
//! the image again from the workspace gives what Codex would have read, and the output is built
//! as Codex 0.163 builds it, measured against it: its messages, and its resizing. A resized image
//! is re-encoded by the `image` crate rather than by Codex, so it has Codex's size but not
//! necessarily Codex's bytes. Start at [`output`].
#[cfg(test)]
mod tests;

use std::{io::Cursor, path::Path};

use base64::{Engine, engine::general_purpose::STANDARD};
use image::imageops::FilterType;
use serde_json::{Value, json};
use url::Url;

use crate::{
    file_store::FileStore,
    harness::codex::exec_server::{WorkspaceCalls, answer_file_operation},
};

/// Codex scales an image down until its longer side is at most this many pixels.
const LONGEST_SIDE: f64 = 2048.0;

/// Codex counts an image in square patches this many pixels wide.
const PATCH_SIDE: f64 = 32.0;

/// Codex scales an image down until it covers at most this many patches.
const MOST_PATCHES: f64 = 2500.0;

/// The output Codex gives the model for `view_image` of `path`, relative to the thread's
/// `workdir`, reading it through the workspace at `calls` as the exec-server does.
pub(super) async fn output(
    path: &str,
    workdir: &str,
    calls: &WorkspaceCalls,
    file_store: &dyn FileStore,
) -> Value {
    let path = Path::new(workdir).join(path);
    let shown = path.display();
    let uri = Url::from_file_path(&path)
        .expect("a thread's directory is absolute")
        .to_string();
    let metadata = match answer_file_operation(
        "fs/getMetadata",
        json!({"path": uri}),
        calls,
        file_store,
    )
    .await
    {
        Ok(metadata) => metadata,
        Err(message) => {
            return Value::from(format!("unable to locate image at `{shown}`: {message}"));
        }
    };
    if metadata["isFile"] != true {
        return Value::from(format!("image path `{shown}` is not a file"));
    }
    let read =
        match answer_file_operation("fs/readFile", json!({"path": uri}), calls, file_store).await {
            Ok(read) => read,
            Err(message) => {
                return Value::from(format!("unable to locate image at `{shown}`: {message}"));
            }
        };
    let bytes = STANDARD
        .decode(
            read["dataBase64"]
                .as_str()
                .expect("a read file has its contents"),
        )
        .expect("the exec-server encodes contents as base64");
    match image_url(bytes) {
        Some(image_url) => {
            json!([{"type": "input_image", "image_url": image_url, "detail": "high"}])
        }
        None => Value::from("unable to process image: invalid or unsupported image data"),
    }
}

/// The `data:` URL Codex shows the model for an image file's `bytes`, scaled down as Codex scales
/// it: `None` when they aren't an image Codex reads.
fn image_url(bytes: Vec<u8>) -> Option<String> {
    let format = image::guess_format(&bytes).ok()?;
    let image = image::load_from_memory_with_format(&bytes, format).ok()?;
    let (width, height) = size_shown(image.width(), image.height());
    let bytes = if (width, height) == (image.width(), image.height()) {
        bytes
    } else {
        let resized = image.resize_exact(width, height, FilterType::Triangle);
        let mut encoded = Cursor::new(Vec::new());
        resized
            .write_to(&mut encoded, format)
            .expect("an image decoded in a format encodes in it");
        encoded.into_inner()
    };
    Some(format!(
        "data:{};base64,{}",
        format.to_mime_type(),
        STANDARD.encode(bytes)
    ))
}

/// The size Codex scales a `width` by `height` image to: first so its longer side fits, then so
/// it covers few enough patches, rounding as Codex does.
fn size_shown(width: u32, height: u32) -> (u32, u32) {
    let (mut width, mut height) = (f64::from(width), f64::from(height));
    let longest = width.max(height);
    if longest > LONGEST_SIDE {
        let scale = LONGEST_SIDE / longest;
        width = (width * scale).round();
        height = (height * scale).round();
    }
    let patches = (width / PATCH_SIDE).ceil() * (height / PATCH_SIDE).ceil();
    if patches > MOST_PATCHES {
        let shrink = (PATCH_SIDE * PATCH_SIDE * MOST_PATCHES / (width * height)).sqrt();
        let whole_patches = |side: f64| {
            let patches = side * shrink / PATCH_SIDE;
            patches.floor() / patches
        };
        let scale = shrink * whole_patches(width).min(whole_patches(height));
        width = (width * scale).floor();
        height = (height * scale).floor();
    }
    // Both fit in a `u32`, being at most the image's own size.
    (width as u32, height as u32)
}
