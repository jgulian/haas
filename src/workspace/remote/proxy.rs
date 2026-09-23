use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use reqwest::{Client, Response, Url};

use crate::workspace::{
    WorkspaceData, WorkspaceHint,
    manager::{WorkspaceManager, WorkspaceMetadata, WorkspaceRequest},
};
use crate::{database::WorkspaceRecord, tools::ToolOutput};

/// Forwards to one explicitly configured workspace server. No automatic retries:
/// replaying a create or tool request could duplicate side effects.
pub struct ProxyWorkspaceManager {
    base_url: Url,
    client: Client,
}

impl ProxyWorkspaceManager {
    pub fn new(mut base_url: Url) -> Result<Self> {
        ensure!(
            matches!(base_url.scheme(), "http" | "https"),
            "Workspace URL must use HTTP or HTTPS"
        );
        ensure!(
            base_url.query().is_none() && base_url.fragment().is_none(),
            "Workspace URL cannot contain a query or fragment"
        );
        base_url.set_path(&format!("{}/", base_url.path().trim_end_matches('/')));
        Ok(Self {
            base_url,
            client: Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .build()?,
        })
    }

    fn url(&self, id: Option<&str>, operation: Option<&str>) -> Result<Url> {
        let mut url = self.base_url.join("workspaces")?;
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| anyhow::anyhow!("Invalid workspace URL"))?;
            if let Some(id) = id {
                segments.push(id);
            }
            if let Some(operation) = operation {
                segments.push(operation);
            }
        }
        Ok(url)
    }
}

async fn checked(response: Response) -> Result<Response> {
    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        anyhow::bail!("Workspace server returned {status}: {body}");
    }
    Ok(response)
}

#[async_trait]
impl WorkspaceManager for ProxyWorkspaceManager {
    type Data = WorkspaceData;

    async fn create_workspace(&self, data: WorkspaceData) -> Result<WorkspaceRecord> {
        let archive = tokio::fs::read(data.archive)
            .await
            .context("Read workspace archive")?;
        let response = self
            .client
            .post(self.url(None, None)?)
            .header("content-type", "application/gzip")
            .body(archive)
            .send()
            .await?;
        Ok(checked(response).await?.json().await?)
    }

    async fn hint(&self, id: &str, hint: WorkspaceHint) -> Result<()> {
        let response = self
            .client
            .post(self.url(Some(id), Some("hints"))?)
            .json(&hint)
            .send()
            .await?;
        checked(response).await?;
        Ok(())
    }

    async fn execute(&self, id: &str, request: WorkspaceRequest) -> Result<ToolOutput> {
        let response = self
            .client
            .post(self.url(Some(id), Some("execute"))?)
            .json(&request)
            .send()
            .await?;
        Ok(checked(response).await?.json().await?)
    }

    async fn metadata(&self, id: &str) -> Result<WorkspaceMetadata> {
        let response = self
            .client
            .get(self.url(Some(id), Some("metadata"))?)
            .send()
            .await?;
        Ok(checked(response).await?.json().await?)
    }

    async fn close_workspace(&self, id: &str) -> Result<()> {
        let response = self.client.delete(self.url(Some(id), None)?).send().await?;
        checked(response).await?;
        Ok(())
    }
}
