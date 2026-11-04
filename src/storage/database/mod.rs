//! The records, and the transactions that read and write them. It owns the one lease fence, which
//! every fenced write checks. Messages between participants don't pass through it.

#[cfg(test)]
mod tests;

mod checkpoints;
pub(crate) mod leases;
pub(crate) mod reads;
mod restores;
pub(crate) mod streams;
mod workers;

use std::{env, str::FromStr};

use sqlx::{PgPool, postgres::PgConnectOptions};

pub(crate) struct Database {
    pool: PgPool,
}

impl Database {
    pub(crate) async fn from_env() -> Database {
        let url =
            env::var("HAAS_POSTGRES_URL").expect("HAAS_POSTGRES_URL names the Postgres server");
        let connect_options =
            PgConnectOptions::from_str(&url).expect("HAAS_POSTGRES_URL is a Postgres URL");

        Database::connect(connect_options).await
    }

    pub(super) async fn connect(connect_options: PgConnectOptions) -> Database {
        let pool = PgPool::connect_with(connect_options)
            .await
            .expect("Postgres is reachable");

        Database { pool }
    }
}
