//! Images a harness shows its model from the workspace: a file the workspace copied into the file
//! store with `read_file`, prepared as Codex prepares prompt images (`codex-utils-image`). Uses
//! `file_store`; start at [`Image::read`].

#[cfg(test)]
mod tests;

use std::path::Path;

use codex_utils_image::{PromptImageMode, load_for_prompt_bytes};

use crate::file_store::{FileStore, ObjectKey};

/// What the model sees for a file that is not an image it can be shown (Codex's
/// `VIEW_IMAGE_INVALID_MESSAGE`).
pub(super) const INVALID: &str = "unable to process image: invalid or unsupported image data";

/// An image ready for a model: a PNG, JPEG, GIF or WebP file, decoded and, when it exceeds its
/// limits, downscaled and re-encoded.
#[derive(Debug)]
pub(super) struct Image {
    pub(super) mime: String,
    /// The image as a base64 `data:` URL.
    pub(super) url: String,
}

impl Image {
    /// Read the file-store object `key` and prepare it within `mode`'s limits. A file that is not
    /// an image is the model's mistake, not a failure: it reads as `Ok(Err(INVALID))`.
    ///
    /// # Assumptions
    /// - `key` is the key the workspace answered a `read_file` request with.
    ///
    /// # Errors
    /// The file store fails to give the object back.
    pub(super) async fn read(
        store: &dyn FileStore,
        key: &str,
        mode: PromptImageMode,
    ) -> Result<Result<Self, &'static str>, ()> {
        let key = ObjectKey::new(key).expect("the workspace answers read_file with a valid key");
        let bytes = store
            .get_bytes(&key)
            .await
            .map_err(|error| tracing::error!("Read image {key} from the file store: {error:#}"))?;
        let prepared = tokio::task::spawn_blocking(move || {
            load_for_prompt_bytes(Path::new(key.as_str()), bytes.to_vec(), mode)
        })
        .await
        .expect("preparing an image does not panic");
        Ok(prepared
            .map(|encoded| Self {
                mime: encoded.mime.clone(),
                url: encoded.into_data_url(),
            })
            .map_err(|_| INVALID))
    }
}
