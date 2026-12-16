use instance_config::InstanceConfig;
use machine::SessionInstance;
use sqlx::types::Json;
use sqlx::{PgPool, query, query_as, query_scalar};

use super::SessionError;

/// Deletes `instance` from its Frozen session. A session with a fault keeps
/// its instances.
pub(crate) async fn delete_instance(
    pool: &PgPool,
    instance: SessionInstance,
) -> Result<(), SessionError> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let state: Option<(bool, bool, bool)> = query_as(
        "SELECT session.frozen, session.checkpoint IS NOT NULL, session.fault IS NOT NULL
         FROM sessions AS session
         JOIN instances AS instance ON instance.session = session.id
         WHERE session.id = $1 AND instance.id = $2
         FOR UPDATE OF session",
    )
    .bind(instance.session)
    .bind(instance.id as i64)
    .fetch_optional(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    let (frozen, saved, faulted) = state.ok_or(SessionError::NotFound)?;
    if !frozen {
        return Err(SessionError::NotFrozen);
    }
    if faulted {
        return Err(SessionError::Faulted);
    }

    let deleted: Option<Json<InstanceConfig>> =
        query_scalar("DELETE FROM instances WHERE session = $1 AND id = $2 RETURNING config")
            .bind(instance.session)
            .bind(instance.id as i64)
            .fetch_optional(&mut *transaction)
            .await
            .expect("Postgres is reachable");

    // TODO: Temporary networking workaround until we decide where it belongs.
    // Only deleting an assigned member changes the remaining relays.
    if let Some(Json(config)) = deleted
        && let Some(relay) = config.capabilities.network_relay
        && let Some(mut network) = relay.network
        && network.addresses.remove(&instance.id).is_some()
    {
        if saved {
            return Err(SessionError::SavedNetwork);
        }

        let remaining: Vec<(i64, Json<InstanceConfig>)> =
            query_as("SELECT id, config FROM instances WHERE session = $1 ORDER BY id FOR UPDATE")
                .bind(instance.session)
                .fetch_all(&mut *transaction)
                .await
                .expect("Postgres is reachable");
        for (id, Json(mut config)) in remaining {
            config
                .capabilities
                .set_network(id as usize, &network)
                .ok_or(SessionError::InvalidNetwork)?;
            query("UPDATE instances SET config = $3 WHERE session = $1 AND id = $2")
                .bind(instance.session)
                .bind(id)
                .bind(Json(config))
                .execute(&mut *transaction)
                .await
                .expect("Postgres is reachable");
        }
    }

    transaction.commit().await.expect("Postgres is reachable");

    Ok(())
}
