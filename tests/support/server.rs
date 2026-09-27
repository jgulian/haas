use anyhow::Result;
use axum::Router;
use tokio::{net::TcpListener, task::JoinHandle};

pub(crate) struct Server {
    pub(crate) url: String,
    task: JoinHandle<()>,
}

impl Server {
    pub(crate) async fn start(app: Router) -> Result<Self> {
        Self::serve(TcpListener::bind("127.0.0.1:0").await?, app)
    }

    pub(crate) fn serve(listener: TcpListener, app: Router) -> Result<Self> {
        let url = format!("http://{}", listener.local_addr()?);
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Ok(Self { url, task })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}
