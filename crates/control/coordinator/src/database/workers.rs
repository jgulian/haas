use sqlx::{PgPool, query_scalar};

use crate::lease::WorkerConfig;

pub(crate) async fn register_worker(pool: &PgPool, config: &WorkerConfig, address: &str) -> i64 {
    query_scalar(
        "INSERT INTO workers (
             address, firecracker_memory_gb, firecracker_cpus, qemu_memory_gb, qemu_cpus
         )
         VALUES ($1, $2, $3, $4, $5)
         RETURNING id",
    )
    .bind(address)
    .bind(config.firecracker_memory_gb as i64)
    .bind(config.firecracker_cpus as i64)
    .bind(config.qemu_memory_gb as i64)
    .bind(config.qemu_cpus as i64)
    .fetch_one(pool)
    .await
    .expect("Worker address is unused and Postgres is reachable")
}

#[cfg(test)]
mod tests {
    use sqlx::{PgPool, query_as};

    use crate::lease::WorkerConfig;
    use testing::TestDatabase;

    #[tokio::test]
    async fn registering_a_worker_inserts_its_row() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let (certificate, key) = testing::tunnel_certificate();

        // Execution
        let worker = super::register_worker(
            &pool,
            &WorkerConfig {
                firecracker_memory_gb: 2,
                firecracker_cpus: 2,
                qemu_memory_gb: 4,
                qemu_cpus: 4,
                address: None,
                certificate,
                key: key.into(),
            },
            "worker:1",
        )
        .await;

        // Checks
        let stored: (String, i64, i64, i64, i64) = query_as(
            "SELECT address, firecracker_memory_gb, firecracker_cpus, qemu_memory_gb, qemu_cpus
             FROM workers WHERE id = $1",
        )
        .bind(worker)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, ("worker:1".into(), 2, 2, 4, 4));
    }
}
