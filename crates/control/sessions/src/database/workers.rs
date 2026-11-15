use sqlx::{PgPool, query_scalar};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerKind {
    Workspace { memory_gbs: u64, cpus: u64 },
    Harness { slots: u64 },
}

pub async fn register_worker(pool: &PgPool, kind: WorkerKind, address: &str) -> i64 {
    let (kind, memory_gbs, cpus) = match kind {
        WorkerKind::Workspace { memory_gbs, cpus } => ("workspace", memory_gbs, cpus),
        WorkerKind::Harness { slots } => ("harness", slots, slots),
    };

    query_scalar(
        "INSERT INTO workers (kind, address, memory_gbs, cpus)
         VALUES ($1::worker_kind, $2, $3, $4)
         RETURNING id",
    )
    .bind(kind)
    .bind(address)
    .bind(memory_gbs as i64)
    .bind(cpus as i64)
    .fetch_one(pool)
    .await
    .expect("Postgres is reachable")
}

#[cfg(test)]
mod tests {
    use sqlx::{PgPool, query_as};

    use crate::workers::WorkerKind;
    use testing::TestDatabase;

    #[tokio::test]
    async fn registering_a_worker_inserts_its_row() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;

        // Execution
        let worker = super::register_worker(
            &pool,
            WorkerKind::Workspace {
                memory_gbs: 4,
                cpus: 4,
            },
            "workspace:1",
        )
        .await;

        // Checks
        let stored: (String, String, i64, i64) =
            query_as("SELECT kind::TEXT, address, memory_gbs, cpus FROM workers WHERE id = $1")
                .bind(worker)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(stored, ("workspace".into(), "workspace:1".into(), 4, 4));
    }
}
