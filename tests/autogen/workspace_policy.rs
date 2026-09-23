use super::*;

struct TestWorkspace;

impl WorkspaceResidencySource for TestWorkspace {
    fn residency(&self) -> Option<crate::workspace::WorkspaceResidency> {
        Some(crate::workspace::WorkspaceResidency::Resident)
    }
}

#[test]
fn reference_count_hibernates_only_on_last_finish() -> Result<()> {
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
    assert!(one_left.is_empty());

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
    policy.active_turns.insert("workspace-1".into(), usize::MAX);
    assert!(
        policy
            .on_hint("workspace-1", WorkspaceHint::TurnStarted, &workspaces)
            .is_err()
    );
    policy.forget("workspace-1");
    assert!(policy.active_turns.is_empty());

    Ok(())
}
