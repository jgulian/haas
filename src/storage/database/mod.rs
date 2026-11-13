//! The records, and the transactions that read and write them. It owns the one lease fence, which
//! every fenced write checks. Messages between participants don't pass through it.

#[cfg(test)]
mod tests;

mod checkpoints;
pub(crate) mod leases;
pub(crate) mod reads;
mod restores;
pub(crate) mod send_message_requests;
pub(crate) mod streams;
mod workers;

use std::{env, str::FromStr};

use sqlx::{PgPool, postgres::PgConnectOptions};

/// The Postgres server `HAAS_POSTGRES_URL` names, which holds the coordinator's tables and the
/// API's.
pub(crate) fn connect_options_from_env() -> PgConnectOptions {
    let url = env::var("HAAS_POSTGRES_URL").expect("HAAS_POSTGRES_URL names the Postgres server");

    PgConnectOptions::from_str(&url).expect("HAAS_POSTGRES_URL is a Postgres URL")
}

#[derive(Clone)]
pub(crate) struct Database {
    pool: PgPool,
}

impl Database {
    pub(crate) async fn connect(connect_options: PgConnectOptions) -> Database {
        let pool = PgPool::connect_with(connect_options)
            .await
            .expect("Postgres is reachable");

        Database { pool }
    }
}
