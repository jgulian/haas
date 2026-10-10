//! Images in the thread log. The manager stores each image `data:` URL a harness entry holds as a
//! reference to a file-store object, so the log, its readers and the responder websocket carry
//! keys instead of image bytes, and gives the URLs back when its harness reads the log. Uses
//! `file_store`; start at [`LogImages`].

#[cfg(test)]
mod tests;

use std::{collections::HashMap, sync::Arc};

use anyhow::Result;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    database::LogRow,
    file_store::{FileStore, ObjectKey},
};

/// What starts a reference, `haas-file:<mime>;files/<id>`, which stands where a
/// `data:<mime>;base64,...` URL stood. Clients that call the model put the URL back.
const SCHEME: &str = "haas-file:";

/// One session's images: the file store they live in, and every image already stored or read,
/// as its `data:` URL by reference, so a log that repeats an image, as each model request repeats
/// its history, stores and reads it once.
pub(super) struct LogImages {
    store: Arc<dyn FileStore>,
    urls: HashMap<String, String>,
}

impl LogImages {
    pub(super) fn new(store: Arc<dyn FileStore>) -> Self {
        Self {
            store,
            urls: HashMap::new(),
        }
    }

    /// Replace every string in `data` that is a base64 image `data:` URL with a reference to an
    /// object holding its bytes, stored before this returns. The object's ID derives from the
    /// bytes. A URL whose base64 isn't canonical stays, as no reference could give it back exactly.
    ///
    /// # Errors
    /// - The file store fails. Objects already stored stay, unreferenced.
    pub(super) async fn detach(&mut self, data: &mut Value) -> Result<()> {
        let mut new = Vec::new();
        strings(data, &mut |text| {
            let Some((mime, bytes)) = image(text) else {
                return;
            };
            let digest = Sha256::digest(&bytes);
            let id = Uuid::new_v8(
                digest[..16]
                    .try_into()
                    .expect("a SHA-256 digest is 32 bytes"),
            );
            let reference = format!("{SCHEME}{mime};files/{id}");
            let url = std::mem::replace(text, reference.clone());
            if !self.urls.contains_key(&reference) {
                new.push((format!("files/{id}"), bytes, reference, url));
            }
        });
        for (key, bytes, reference, url) in new {
            let key = ObjectKey::new(key).expect("files/<uuid> is a valid key");
            self.store.put_bytes(&key, bytes.into()).await?;
            self.urls.insert(reference, url);
        }

        Ok(())
    }

    /// Replace every reference in `rows` with the `data:` URL it stood for.
    ///
    /// # Errors
    /// - The file store fails, or lacks a referenced object. `rows` are left unchanged.
    pub(super) async fn attach(&mut self, rows: &mut [LogRow]) -> Result<()> {
        let mut missing = Vec::new();
        for row in rows.iter_mut() {
            strings(&mut row.data, &mut |text| {
                if reference(text).is_some() && !self.urls.contains_key(text.as_str()) {
                    missing.push(text.clone());
                }
            });
        }
        for text in missing {
            let (mime, key) = reference(&text).expect("only references were collected");
            let bytes = self.store.get_bytes(&key).await?;
            let url = format!("data:{mime};base64,{}", STANDARD.encode(bytes));
            self.urls.insert(text, url);
        }
        for row in rows {
            strings(&mut row.data, &mut |text| {
                if let Some(url) = self.urls.get(text.as_str()) {
                    *text = url.clone();
                }
            });
        }

        Ok(())
    }
}

/// Visit every string in `value`.
fn strings(value: &mut Value, visit: &mut impl FnMut(&mut String)) {
    match value {
        Value::String(text) => visit(text),
        Value::Array(items) => items.iter_mut().for_each(|item| strings(item, visit)),
        Value::Object(fields) => fields.values_mut().for_each(|field| strings(field, visit)),
        _ => {}
    }
}

/// The MIME type and bytes of a base64 image `data:` URL that re-encodes to itself.
fn image(text: &str) -> Option<(String, Vec<u8>)> {
    let (mime, encoded) = text.strip_prefix("data:")?.split_once(";base64,")?;
    if !mime.starts_with("image/") || mime.contains([';', ',']) {
        return None;
    }
    let bytes = STANDARD.decode(encoded).ok()?;
    (STANDARD.encode(&bytes) == encoded).then(|| (mime.to_owned(), bytes))
}

/// The MIME type and object key of a reference.
fn reference(text: &str) -> Option<(&str, ObjectKey)> {
    let (mime, key) = text.strip_prefix(SCHEME)?.split_once(';')?;
    let id = key.strip_prefix("files/")?;
    (mime.starts_with("image/") && Uuid::parse_str(id).is_ok()).then(|| {
        (
            mime,
            ObjectKey::new(key).expect("files/<uuid> is a valid key"),
        )
    })
}
