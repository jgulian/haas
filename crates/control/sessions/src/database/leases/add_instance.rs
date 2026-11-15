use sqlx::types::Json;
use sqlx::{PgPool, query, query_scalar};

use super::{InstanceConfig, NOTIFY_FREE_LEASE};

pub async fn add_instance(pool: &PgPool, session: i64, config: &InstanceConfig) -> Option<i64> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let instance = query_scalar(
        "WITH live_workspace AS (
             SELECT FROM instances
             WHERE session = $1 AND kind = 'workspace' AND ended_reason IS NULL
             LIMIT 1
             FOR SHARE
         )
         INSERT INTO instances (session, kind, config)
         SELECT $1, $2, $3
         WHERE $2 = 'workspace'::instance_kind OR EXISTS (SELECT FROM live_workspace)
         RETURNING id",
    )
    .bind(session)
    .bind(config.kind())
    .bind(Json(config))
    .fetch_optional(&mut *transaction)
    .await
    .expect("Postgres is reachable")?;

    query(NOTIFY_FREE_LEASE)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    Some(instance)
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32};

    use sqlx::types::Json;
    use sqlx::{PgPool, query_as};

    use crate::leases;
    use crate::leases::{InstanceConfig, InstanceKind, ModelRequestHandler, SessionMetadata};
    use testing::TestDatabase;

    #[tokio::test]
    async fn adding_a_workspace_inserts_it_into_a_new_session() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let session = leases::add_session(
            &pool,
            &SessionMetadata {
                harness_model: "open-test-model".into(),
                reasoning_effort: None,
                context_window: 272000,
                tools: Vec::new(),
                model_request_handler: ModelRequestHandler::Remote {
                    url: "http://localhost/v1/responses".into(),
                    credentials: "test".into(),
                },
            },
        )
        .await;
        let workspace = InstanceConfig::Workspace {
            memory_gbs: NonZeroU16::new(4).unwrap(),
            cpus: NonZeroU16::new(4).unwrap(),
            disk_gbs: NonZeroU32::MIN,
        };

        // Execution
        let instance = super::add_instance(&pool, session, &workspace)
            .await
            .unwrap();

        // Checks
        let (stored_session, kind, Json(config)): (i64, InstanceKind, Json<InstanceConfig>) =
            query_as("SELECT session, kind, config FROM instances WHERE id = $1")
                .bind(instance)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            (stored_session, kind, config),
            (session, InstanceKind::Workspace, workspace)
        );
    }
}
