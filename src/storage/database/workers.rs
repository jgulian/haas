use sqlx::query_scalar;

use super::Database;
use crate::coordinator::registry::WorkerKind;

impl Database {
    pub(crate) async fn register_worker(&self, kind: WorkerKind, address: &str) -> i64 {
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
        .fetch_one(&self.pool)
        .await
        .expect("Postgres is reachable")
    }
}
