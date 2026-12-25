//! The guest's routed requests, their replies, and which of them a committed
//! checkpoint holds.

use std::collections::BTreeMap;

use bytes::Bytes;
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use uuid::Uuid;

use crate::route::RouteCheckpoint;

/// Headers as they're saved and compared: each name and value, in order.
pub(crate) type Headers = Vec<(String, Vec<u8>)>;

/// A request the guest sent a route. Two are the same request when all of this
/// is the same.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Request {
    pub(crate) method: String,
    /// Its path, with its query.
    pub(crate) path_and_query: String,
    pub(crate) headers: Headers,
    #[serde(with = "serde_bytes")]
    pub(crate) body: Vec<u8>,
}

/// The reply to a [`Request`], which came from its route's server.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Reply {
    pub(crate) status: u16,
    pub(crate) headers: Headers,
    pub(crate) body: Bytes,
}

/// A request the guest hasn't been given the reply to, as it's saved.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Exchange {
    pub(crate) request: Request,
    /// Sent with the request every time it's sent on, so the server can tell a
    /// repeat. It's random, since sessions restored from one checkpoint go on
    /// separately.
    pub(crate) idempotency_key: String,
    pub(crate) reply: Option<Reply>,
}

/// How much of an [`Exchange`] a save or a checkpoint holds.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Held {
    Nothing,
    Request,
    Reply,
}

/// An [`Exchange`] the gateway keeps.
struct Kept {
    exchange: Exchange,
    /// What the last checkpoint taken holds.
    saved: Held,
    /// What a committed checkpoint holds.
    committed: Held,
    /// Whether it came from a save and no request of the guest's has taken it
    /// yet.
    claimable: bool,
}

#[derive(Default)]
struct Table {
    /// The ID the next exchange gets.
    next_id: u64,
    kept: BTreeMap<u64, Kept>,
}

/// The exchanges a gateway keeps, by an ID of its own. Waiting on them waits for
/// their changes.
#[derive(Default)]
pub(crate) struct Exchanges {
    table: watch::Sender<Table>,
}

impl Exchanges {
    /// The exchanges a save holds, each of which [`Exchanges::claim`] gives
    /// once. None is committed until [`Exchanges::commit`].
    pub(crate) fn restore(saved: Vec<Exchange>) -> Exchanges {
        let kept: BTreeMap<u64, Kept> = (0..)
            .zip(saved)
            .map(|(id, exchange)| {
                let kept = Kept {
                    saved: exchange.held(),
                    committed: Held::Nothing,
                    claimable: true,
                    exchange,
                };

                (id, kept)
            })
            .collect();
        let table = Table {
            next_id: kept.len() as u64,
            kept,
        };

        Exchanges {
            table: watch::Sender::new(table),
        }
    }

    /// The exchanges to save.
    pub(crate) fn save(&self) -> Vec<Exchange> {
        self.table
            .borrow()
            .kept
            .values()
            .map(|kept| kept.exchange.clone())
            .collect()
    }

    /// Notes what of each exchange the checkpoint being taken holds, for
    /// [`Exchanges::commit`]. What arrives between this and the
    /// [`Exchanges::save`] that follows is saved, but counts as not in the
    /// checkpoint.
    pub(crate) fn mark_saved(&self) {
        self.table.send_modify(|table| {
            for kept in table.kept.values_mut() {
                kept.saved = kept.exchange.held();
            }
        });
    }

    /// Takes it that the checkpoint of the last [`Exchanges::mark_saved`]
    /// committed. What arrived after stays uncommitted.
    pub(crate) fn commit(&self) {
        self.table.send_modify(|table| {
            for kept in table.kept.values_mut() {
                kept.committed = kept.saved;
            }
        });
    }

    /// Keeps `request`, which the guest just sent for the first time, and gives
    /// its ID.
    pub(crate) fn add(&self, request: Request) -> u64 {
        let exchange = Exchange {
            request,
            idempotency_key: Uuid::new_v4().to_string(),
            reply: None,
        };
        let mut id = 0;
        self.table.send_modify(|table| {
            id = table.next_id;
            table.next_id += 1;
            table.kept.insert(
                id,
                Kept {
                    exchange,
                    saved: Held::Nothing,
                    committed: Held::Nothing,
                    claimable: false,
                },
            );
        });

        id
    }

    /// Takes the oldest claimable exchange whose request is `request`, and
    /// gives its ID.
    pub(crate) fn claim(&self, request: &Request) -> Option<u64> {
        let mut claimed = None;
        self.table.send_if_modified(|table| {
            let found = table
                .kept
                .iter_mut()
                .find(|(_, kept)| kept.claimable && kept.exchange.request == *request);
            if let Some((&id, kept)) = found {
                kept.claimable = false;
                claimed = Some(id);
            }

            false
        });

        claimed
    }

    /// The IDs of the exchanges with no reply.
    pub(crate) fn unreplied(&self) -> Vec<u64> {
        self.table
            .borrow()
            .kept
            .iter()
            .filter(|(_, kept)| kept.exchange.reply.is_none())
            .map(|(&id, _)| id)
            .collect()
    }

    /// The exchange `id`, which is kept.
    pub(crate) fn get(&self, id: u64) -> Exchange {
        self.table.borrow().kept[&id].exchange.clone()
    }

    pub(crate) fn set_reply(&self, id: u64, reply: Reply) {
        self.table.send_modify(|table| {
            table
                .kept
                .get_mut(&id)
                .expect("An exchange is kept until it has a reply")
                .exchange
                .reply = Some(reply);
        });
    }

    /// Forgets the exchange `id`: the guest was given its reply, or there's
    /// none to give.
    pub(crate) fn remove(&self, id: u64) {
        self.table.send_modify(|table| {
            table.kept.remove(&id);
        });
    }

    /// Waits until a committed checkpoint holds the request of exchange `id`.
    pub(crate) async fn committed_request(&self, id: u64) {
        self.table
            .subscribe()
            .wait_for(|table| table.kept[&id].committed >= Held::Request)
            .await
            .expect("The exchanges outlive their waiters");
    }

    /// Waits for the reply the guest is given for exchange `id`, on a route that
    /// checkpoints as `checkpoint` says. Gives `None` if the exchange is
    /// removed without one.
    pub(crate) async fn reply(&self, id: u64, checkpoint: RouteCheckpoint) -> Option<Reply> {
        let mut table = self.table.subscribe();
        let table = table
            .wait_for(|table| {
                table.kept.get(&id).is_none_or(|kept| {
                    kept.exchange.reply.is_some()
                        && (checkpoint == RouteCheckpoint::Never || kept.committed == Held::Reply)
                })
            })
            .await
            .expect("The exchanges outlive their waiters");

        table.kept.get(&id)?.exchange.reply.clone()
    }
}

impl Exchange {
    /// What a save of the exchange holds now.
    fn held(&self) -> Held {
        match self.reply {
            Some(_) => Held::Reply,
            None => Held::Request,
        }
    }
}

/// `headers` without those that are only for one connection, or that give the
/// length of a body, which whoever sends it on gives again.
pub(crate) fn end_to_end(headers: &HeaderMap) -> Headers {
    let named_by_connection: Vec<String> = headers
        .get_all("connection")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(|name| name.trim().to_ascii_lowercase())
        .collect();

    headers
        .iter()
        .filter(|(name, _)| {
            !matches!(
                name.as_str(),
                "connection"
                    | "keep-alive"
                    | "proxy-authenticate"
                    | "proxy-authorization"
                    | "proxy-connection"
                    | "te"
                    | "trailer"
                    | "transfer-encoding"
                    | "upgrade"
                    | "content-length"
            ) && !named_by_connection.contains(&name.as_str().to_owned())
        })
        .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
        .collect()
}

/// `headers`, which [`end_to_end`] gave, as a header map.
pub(crate) fn header_map(headers: &Headers) -> HeaderMap {
    headers
        .iter()
        .map(|(name, value)| {
            let name = HeaderName::from_bytes(name.as_bytes()).expect("A saved header has a name");
            let value = HeaderValue::from_bytes(value).expect("A saved header has a value");

            (name, value)
        })
        .collect()
}
