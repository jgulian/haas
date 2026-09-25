use std::path::PathBuf;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use super::FileOffset;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadFile {
    pub path: PathBuf,
    #[serde(default)]
    pub options: ReadFileOptions,
}

impl ReadFile {
    pub(crate) fn select(&self, content: &[u8]) -> Result<Vec<u8>> {
        let options = &self.options;
        let lines: Vec<&[u8]> = content.split_inclusive(|byte| *byte == b'\n').collect();
        let first = match options.offset {
            FileOffset::Start(offset) => {
                offset.checked_add(1).context("Read offset is too large")?;
                if let Some(limit) = options.limit {
                    offset
                        .checked_add(limit)
                        .context("Read range is too large")?;
                }
                offset.min(lines.len())
            }
            FileOffset::End(offset) => {
                let count = if offset < 0 && options.limit != Some(0) {
                    offset.unsigned_abs()
                } else {
                    0
                };
                lines.len().saturating_sub(count)
            }
        };
        let count = options.limit.unwrap_or(usize::MAX).min(lines.len() - first);
        let start: usize = lines[..first].iter().map(|line| line.len()).sum();
        let length: usize = lines[first..first + count]
            .iter()
            .map(|line| line.len())
            .sum();

        let mut selected = content[start..start + length].to_vec();
        let sed = matches!(options.offset, FileOffset::Start(offset) if offset != 0 || options.limit.is_some());
        if sed && !selected.is_empty() && !selected.ends_with(b"\n") {
            selected.push(b'\n');
        }

        Ok(selected)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ReadFileOptions {
    /// Starting position in lines. Selection always proceeds toward EOF.
    pub offset: FileOffset,
    /// Maximum lines returned; None reads to the end.
    pub limit: Option<usize>,
}
