//! What tests share: scratch directories in the worktree's `target/tmp` instead
//! of `/tmp`, the reference Alpine image `images/alpine-qemu/build.sh` builds,
//! and Postgres databases.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::str::FromStr;
use std::{env, fs, thread};

use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rcgen::generate_simple_self_signed;
use sqlx::postgres::PgConnectOptions;
use sqlx::{AssertSqlSafe, Connection, PgConnection, raw_sql};
use tempfile::TempDir;
use tokio::runtime::Builder;
use uuid::Uuid;

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

/// A new, empty database on the Postgres server `HAAS_TEST_POSTGRES_URL` names.
/// It's dropped when this is.
pub struct TestDatabase {
    server: String,
    name: String,
    pub connect_options: PgConnectOptions,
}

impl TestDatabase {
    pub async fn create() -> TestDatabase {
        let server = env::var("HAAS_TEST_POSTGRES_URL")
            .expect("HAAS_TEST_POSTGRES_URL names a Postgres server for the tests");
        let name = format!("haas_test_{}", Uuid::new_v4().simple());

        let mut admin = PgConnection::connect(&server).await.unwrap();
        raw_sql(AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&mut admin)
            .await
            .unwrap();

        let connect_options = PgConnectOptions::from_str(&server).unwrap().database(&name);

        TestDatabase {
            server,
            name,
            connect_options,
        }
    }
}

impl Drop for TestDatabase {
    fn drop(&mut self) {
        let server = self.server.clone();
        let name = self.name.clone();

        let dropped = thread::spawn(move || {
            let runtime = Builder::new_current_thread().enable_all().build().unwrap();

            runtime.block_on(async {
                let mut admin = PgConnection::connect(&server).await.unwrap();
                raw_sql(AssertSqlSafe(format!("DROP DATABASE {name} WITH (FORCE)")))
                    .execute(&mut admin)
                    .await
                    .unwrap();
            });
        });

        dropped.join().unwrap();
    }
}

/// A directory in `target/tmp`, removed when dropped.
///
/// TODO: Delete this when we write a script that runs the tests. The script
/// should set the temporary directory's path (`TMPDIR`) to `target/tmp`, and
/// the tests should then call `tempfile::tempdir()` themselves.
pub fn scratch() -> TempDir {
    let tmp = Path::new(ROOT).join("target/tmp");
    fs::create_dir_all(&tmp).unwrap();

    tempfile::tempdir_in(tmp).unwrap()
}

/// The reference Alpine image's directory, `target/images/alpine-qemu`, built
/// the first time a test asks.
///
/// TODO: Move building the image to the script that runs the tests, so a test
/// doesn't have to call this to get it built.
pub fn alpine_qemu() -> PathBuf {
    image("alpine-qemu")
}

/// TODO: Move building the image to the script that runs the tests, so a test
/// doesn't have to call this to get it built.
pub fn alpine_firecracker() -> PathBuf {
    image("alpine-firecracker")
}

fn image(name: &str) -> PathBuf {
    let image = Path::new(ROOT).join("target/images").join(name);
    let built = Command::new(Path::new(ROOT).join("images").join(name).join("build.sh"))
        .arg(&image)
        .status();
    assert!(built.unwrap().success(), "The {name} image builds");

    image
}

pub fn tunnel_certificate() -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
    let certified = generate_simple_self_signed(vec!["haas".to_string()]).unwrap();
    let key = PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());

    (certified.cert.der().clone(), key.into())
}
