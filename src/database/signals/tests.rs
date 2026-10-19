use std::{cell::RefCell, time::Duration};

use super::*;
use crate::{
    database::{Consistency, Database, Keyed, postgres::ScratchDatabase},
    workspace::vm::DeviceConfig,
};

#[tokio::test]
async fn a_subscription_is_told_which_workspace_a_commit_created() {
    let scratch = ScratchDatabase::create(None).await;
    let database = Database::open(&scratch.url()).await.unwrap();
    let mut changes = database.subscribe();

    let Keyed::Created(workspace) = database
        .create_workspace(
            None,
            None,
            &DeviceConfig::default(),
            None,
            Consistency::default(),
            None,
        )
        .await
        .unwrap()
    else {
        unreachable!("a new key creates a workspace");
    };
    let seen = RefCell::new(Vec::new());
    tokio::time::timeout(
        Duration::from_secs(5),
        changes.changed(
            |signal| {
                seen.borrow_mut().push(signal);
                true
            },
            None,
        ),
    )
    .await
    .expect("the commit is announced")
    .unwrap();

    assert_eq!(seen.into_inner(), vec![Signal::Workspace(workspace)]);
}
