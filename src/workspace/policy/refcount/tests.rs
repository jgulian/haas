use super::*;

struct TestWorkspace;

impl WorkspaceResidencySource for TestWorkspace {
    fn residency(&self) -> crate::workspace::WorkspaceResidency {
        crate::workspace::WorkspaceResidency::Resident
    }
}

#[test]
fn reference_count_hibernates_on_last_finish_and_persists_otherwise() -> Result<()> {
    let mut policy = RefCountedTurnPolicy::default();
    let workspaces = HashMap::from([("workspace-1".into(), TestWorkspace)]);

    let first = policy.on_hint("workspace-1", WorkspaceHint::TurnStarted, &workspaces)?;
    assert_eq!(
        first,
        vec![ResidencyAction::Resume {
            workspace_id: "workspace-1".into()
        }]
    );
    let second = policy.on_hint("workspace-1", WorkspaceHint::TurnStarted, &workspaces)?;
    assert_eq!(second, first);

    let one_left = policy.on_hint("workspace-1", WorkspaceHint::TurnFinished, &workspaces)?;
    assert_eq!(
        one_left,
        vec![ResidencyAction::Persist {
            workspace_id: "workspace-1".into()
        }]
    );

    let last = policy.on_hint("workspace-1", WorkspaceHint::TurnFinished, &workspaces)?;
    assert_eq!(
        last,
        vec![ResidencyAction::Hibernate {
            workspace_id: "workspace-1".into()
        }]
    );
    assert!(policy.active_turns.is_empty());
    assert!(
        policy
            .on_hint("workspace-1", WorkspaceHint::TurnFinished, &workspaces)
            .is_err()
    );
    policy.on_hint("workspace-1", WorkspaceHint::TurnStarted, &workspaces)?;
    policy.forget("workspace-1");
    assert!(policy.active_turns.is_empty());

    Ok(())
}
