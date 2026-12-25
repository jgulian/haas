use std::env;

use sqlx::PgPool;

/// The environment variable that names the Postgres server, which the haas
/// binary also reads its `--postgres-url` from.
const POSTGRES_URL_VARIABLE: &str = "HAAS_POSTGRES_URL";

/// The database an agent's user messages and history are in, connected to on
/// first use.
///
/// It's taken from the environment, which is bad: an agent on a worker started
/// with `--postgres-url` and no variable can't find its database, and nothing
/// in the capability's signature says it uses one. A capability is only given
/// its state and its [`machine::Control`], so there's no better place to get it
/// today.
///
/// TODO: refactor so capabilities are passed the configuration and services
/// they need.
pub fn connect() -> PgPool {
    let url = env::var(POSTGRES_URL_VARIABLE)
        .expect("HAAS_POSTGRES_URL names the Postgres server for an agent");

    PgPool::connect_lazy(&url).expect("HAAS_POSTGRES_URL is a Postgres URL")
}
