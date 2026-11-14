use tokio::sync::mpsc;

use super::{Command, HttpRequest, head::Head, stream::RelayStream};

pub struct Route {
    pub matches: Match,
    pub to: Destination,
}

pub enum Match {
    Connect { host: HostPattern, port: u16 },
    Path(String),
}

pub enum HostPattern {
    Exact(String),
    Subdomains(String),
}

pub enum Destination {
    Requests(mpsc::UnboundedSender<HttpRequest>),
    Streams(mpsc::UnboundedSender<RelayStream>),
}

pub struct Routed {
    pub(super) id: u64,
    pub(super) commands: mpsc::UnboundedSender<Command>,
}

impl Match {
    pub(super) fn matches(&self, head: &Head) -> bool {
        match self {
            Match::Connect { host, port } => {
                head.method == "CONNECT"
                    && head
                        .path
                        .rsplit_once(':')
                        .is_some_and(|(asked, asked_port)| {
                            host.matches(asked) && asked_port.parse() == Ok(*port)
                        })
            }
            Match::Path(prefix) => head.method != "CONNECT" && head.path.starts_with(prefix),
        }
    }
}

impl HostPattern {
    fn matches(&self, host: &str) -> bool {
        let host = host.to_ascii_lowercase();
        match self {
            HostPattern::Exact(name) => host == name.to_ascii_lowercase(),
            HostPattern::Subdomains(name) => {
                host.ends_with(&format!(".{}", name.to_ascii_lowercase()))
            }
        }
    }
}

impl Drop for Routed {
    fn drop(&mut self) {
        let _ = self.commands.send(Command::Remove { id: self.id });
    }
}
