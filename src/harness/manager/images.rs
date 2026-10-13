//! Images a harness's runtime or its model put in the log as `data:` URLs, such as a code-mode
//! script's image output; the images HaaS reads for a harness already reach it as references
//! (see `harness::image`). The manager stores each such URL as a reference before committing, so
//! the log and the responder websocket carry keys instead of image bytes. Uses `file_store`
//! through `harness::image`; start at [`LogImages`].

#[cfg(test)]
mod tests;

use std::collections::HashMap;

use anyhow::Result;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    file_store::{FileStore, ObjectKey},
    harness::image::{Image, SCHEME},
};

/// One session's stored images: the reference for each `data:` URL already stored, by the
/// SHA-256 digest of the URL, so a log that repeats an image, as each model request repeats its
/// history, decodes and stores it once.
#[derive(Default)]
pub(super) struct LogImages {
    references: HashMap<[u8; 32], String>,
}

impl LogImages {
    /// Replace every string in `data` that is a base64 image `data:` URL with a reference to an
    /// object in `store` holding its bytes, stored before this returns.
    ///
    /// # Errors
    /// - The file store fails. Objects already stored stay, unreferenced, and `data` may hold
    ///   some URLs replaced and some not.
    pub(super) async fn detach(&mut self, store: &dyn FileStore, data: &mut Value) -> Result<()> {
        let mut texts = Vec::new();
        strings(data, &mut texts);
        for text in texts {
            let Some((mime, encoded)) = parts(text) else {
                continue;
            };
            let digest: [u8; 32] = Sha256::digest(text.as_bytes()).into();
            let reference = match self.references.get(&digest) {
                Some(reference) => reference.clone(),
                None => {
                    let Ok(bytes) = STANDARD.decode(encoded) else {
                        continue;
                    };
                    let image = Image::store(store, mime.to_owned(), Bytes::from(bytes)).await?;
                    self.references.insert(digest, image.url.clone());
                    image.url
                }
            };
            *text = reference;
        }

        Ok(())
    }

    /// Replace every image reference in `data` with the base64 `data:` URL it stands for, as the
    /// client that calls a model does.
    ///
    /// # Assumptions
    /// - Every reference in `data` names an object HaaS stored.
    ///
    /// # Errors
    /// - The file store fails. `data` may hold some references replaced and some not.
    pub(super) async fn attach(store: &dyn FileStore, data: &mut Value) -> Result<()> {
        let mut texts = Vec::new();
        strings(data, &mut texts);
        let mut urls: HashMap<String, String> = HashMap::new();
        for text in texts {
            let Some((mime, key)) = text
                .strip_prefix(SCHEME)
                .and_then(|reference| reference.split_once(';'))
            else {
                continue;
            };
            let url = match urls.get(text.as_str()) {
                Some(url) => url.clone(),
                None => {
                    let key = ObjectKey::new(key).expect("an image reference names a valid key");
                    let bytes = store.get_bytes(&key).await?;
                    let url = format!("data:{mime};base64,{}", STANDARD.encode(bytes));
                    urls.insert(text.clone(), url.clone());
                    url
                }
            };
            *text = url;
        }

        Ok(())
    }
}

/// Every string in `value`, appended to `found`.
fn strings<'a>(value: &'a mut Value, found: &mut Vec<&'a mut String>) {
    match value {
        Value::String(text) => found.push(text),
        Value::Array(items) => items.iter_mut().for_each(|item| strings(item, found)),
        Value::Object(fields) => fields.values_mut().for_each(|field| strings(field, found)),
        _ => {}
    }
}

/// The MIME type and base64 text of a base64 image `data:` URL.
fn parts(text: &str) -> Option<(&str, &str)> {
    let (mime, encoded) = text.strip_prefix("data:")?.split_once(";base64,")?;
    (mime.starts_with("image/") && !mime.contains([';', ','])).then_some((mime, encoded))
}
