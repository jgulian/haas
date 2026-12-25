//! Where the gateway forwards the HTTP requests a guest sends it.

use reqwest::Url;
use serde::{Deserialize, Serialize};

/// Where the gateway forwards the requests under one path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Route {
    /// The route takes this path and the paths under it.
    pub path_prefix: String,
    /// Where the prefix is forwarded to: what a request's path has past the
    /// prefix, and its query, are added to it.
    pub url: String,
    /// Sent as a bearer token in place of any `Authorization` the guest sent.
    /// Without them, the guest's is sent on.
    pub credentials: Option<String>,
    /// When the route's requests checkpoint the session.
    pub checkpoint: RouteCheckpoint,
}

/// When a route's requests checkpoint the session.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum RouteCheckpoint {
    /// Never.
    #[default]
    Never,
    /// When the reply arrives, which the guest is given only once a committed
    /// checkpoint holds it.
    OnReply,
    /// As [`RouteCheckpoint::OnReply`], and also when the guest sends the
    /// request, which is sent on only once a committed checkpoint holds it.
    OnRequestAndReply,
}

impl Route {
    /// What `path`, a request's path, has past the route's prefix, if the route
    /// takes it.
    pub(crate) fn rest_of<'a>(&self, path: &'a str) -> Option<&'a str> {
        path.strip_prefix(self.path_prefix.trim_end_matches('/'))
            .filter(|rest| rest.is_empty() || rest.starts_with('/'))
    }

    /// The URL a request the route takes is forwarded to, given its path and
    /// query. The guest chose them, so this gives `None` for a path that would
    /// leave [`Route::url`]'s path, as one with `..` in it can.
    pub(crate) fn url_for(&self, path_and_query: &str) -> Option<Url> {
        let (path, query) = match path_and_query.split_once('?') {
            Some((path, query)) => (path, Some(query)),
            None => (path_and_query, None),
        };
        let rest = self.rest_of(path)?;
        let base = Url::parse(&self.url).expect("A route's URL is a URL");
        let mut url = if rest.is_empty() {
            base.clone()
        } else {
            Url::parse(&format!("{}{rest}", self.url.trim_end_matches('/'))).ok()?
        };
        if query.is_some() {
            url.set_query(query);
        }

        let under = url.path().strip_prefix(base.path().trim_end_matches('/'))?;
        (rest.is_empty() || under.starts_with('/')).then_some(url)
    }
}
