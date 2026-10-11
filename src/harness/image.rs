//! Images a harness shows its model: a file the workspace copied into the file store with
//! `read_file`, prepared as Codex prepares prompt images (`codex-utils-image`), and stored again
//! so harnesses, the log and the responder websocket carry a reference instead of its bytes. Uses
//! `file_store`; start at [`Image::read`].

#[cfg(test)]
mod tests;

use std::path::Path;

use anyhow::Result;
use bytes::Bytes;
use codex_utils_image::{PromptImageMode, load_for_prompt_bytes};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::file_store::{FileStore, ObjectKey};

/// What the model sees for a file that is not an image it can be shown (Codex's
/// `VIEW_IMAGE_INVALID_MESSAGE`).
pub(super) const INVALID: &str = "unable to process image: invalid or unsupported image data";

/// What starts a reference, `haas-file:<mime>;files/<id>`, which harnesses hold where an image
/// `data:<mime>;base64,...` URL would stand. The client that calls the model puts the URL back.
pub(super) const SCHEME: &str = "haas-file:";

/// An image stored for a model: a PNG, JPEG, GIF or WebP file, decoded and, when it exceeds its
/// limits, downscaled and re-encoded.
#[derive(Debug)]
pub(super) struct Image {
    pub(super) mime: String,
    /// The image as a reference to its stored bytes (see [`SCHEME`]).
    pub(super) url: String,
}

impl Image {
    /// Read the file-store object `key`, prepare it within `mode`'s limits, and store the
    /// prepared bytes. A file that is not an image is the model's mistake, not a failure: it reads
    /// as `Ok(Err(INVALID))`.
    ///
    /// # Assumptions
    /// - `key` is the key the workspace answered a `read_file` request with.
    ///
    /// # Errors
    /// The file store fails to give the object back or to store the prepared image.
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
        let Ok(encoded) = prepared else {
            return Ok(Err(INVALID));
        };
        let image = Self::store(store, encoded.mime, Bytes::copy_from_slice(&encoded.bytes))
            .await
            .map_err(|error| tracing::error!("Store a prepared image: {error:#}"))?;
        Ok(Ok(image))
    }

    /// Store `bytes`, an image of type `mime`, under an ID derived from them, so the same image
    /// is stored once.
    ///
    /// # Errors
    /// - The file store fails.
    pub(super) async fn store(store: &dyn FileStore, mime: String, bytes: Bytes) -> Result<Self> {
        let digest = Sha256::digest(&bytes);
        let id = Uuid::new_v8(
            digest[..16]
                .try_into()
                .expect("a SHA-256 digest is 32 bytes"),
        );
        let key = ObjectKey::new(format!("files/{id}")).expect("files/<uuid> is a valid key");
        store.put_bytes(&key, bytes).await?;
        let url = format!("{SCHEME}{mime};{key}");
        Ok(Self { mime, url })
    }
}
