//! A fresh Postgres database for one test, on the server `HAAS_TEST_POSTGRES_URL` names. The
//! library's unit tests and the integration test crates include this file as a module; start at
//! [`ScratchDatabase::create`].

use std::sync::atomic::{AtomicU32, Ordering};

use sqlx::{AssertSqlSafe, Connection, PgConnection, raw_sql};

/// A database this test run created, dropped with its open connections when this is.
pub(crate) struct ScratchDatabase {
    server: String,
    name: String,
}

impl ScratchDatabase {
    /// Creates a database on the server `HAAS_TEST_POSTGRES_URL` names (for example
    /// `postgres://postgres@127.0.0.1:5432/postgres`), whose user can create databases: empty,
    /// or a copy of `template`. Copying ends every connection still open to `template`, since
    /// Postgres copies only a database nobody is connected to.
    ///
    /// # Panics
    /// - `HAAS_TEST_POSTGRES_URL` is unset, or the server refuses the database.
    pub(crate) async fn create(template: Option<&Self>) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let server = std::env::var("HAAS_TEST_POSTGRES_URL")
            .expect("HAAS_TEST_POSTGRES_URL names a Postgres server for the tests");
        let name = format!(
            "haas_test_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let mut admin = PgConnection::connect(&server)
            .await
            .expect("connect to HAAS_TEST_POSTGRES_URL");
        let mut create = format!("CREATE DATABASE {name}");
        if let Some(template) = template {
            // A dropped pool closes its connections in the background, so some may remain.
            raw_sql(AssertSqlSafe(format!(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                 WHERE datname = '{}'",
                template.name
            )))
            .execute(&mut admin)
            .await
            .expect("end the connections to the template");
            create.push_str(&format!(" TEMPLATE {}", template.name));
        }
        raw_sql(AssertSqlSafe(create))
            .execute(&mut admin)
            .await
            .expect("create a test database");

        Self { server, name }
    }

    /// The URL of the database, on the same server and as the same user.
    pub(crate) fn url(&self) -> String {
        let (base, _) = self
            .server
            .rsplit_once('/')
            .expect("HAAS_TEST_POSTGRES_URL names a database");

        format!("{base}/{}", self.name)
    }
}

impl Drop for ScratchDatabase {
    fn drop(&mut self) {
        let (server, name) = (self.server.clone(), self.name.clone());
        // The test's runtime may be the one dropping this, so the drop runs on its own.
        let dropped = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(async {
                    let mut admin = PgConnection::connect(&server).await?;
                    raw_sql(AssertSqlSafe(format!("DROP DATABASE {name} WITH (FORCE)")))
                        .execute(&mut admin)
                        .await?;
                    anyhow::Ok(())
                })
        })
        .join()
        .expect("dropping a test database doesn't panic");
        if let Err(error) = dropped
            && !std::thread::panicking()
        {
            panic!("Drop the test database {}: {error:#}", self.name);
        }
    }
}
