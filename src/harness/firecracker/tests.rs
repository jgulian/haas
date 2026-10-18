use super::{GuestCommand, MicroVm, Shape};
use crate::harness::Assets;

const SHAPE: Shape = Shape {
    vcpus: 2,
    memory_mib: 2048,
};

#[tokio::test]
#[ignore = "requires KVM and src/harness/image/build.py"]
async fn real_firecracker_runs_codex_and_hermes() {
    let vm = MicroVm::boot(&Assets::built(), SHAPE).await.unwrap();

    let codex = vm
        .run(&GuestCommand::new(["codex", "--version"]))
        .await
        .unwrap();
    assert_eq!(codex.exit_code, 0, "{codex:?}");
    assert_eq!(codex.stdout, "codex-cli 0.163.0\n");

    let hermes = vm
        .run(&GuestCommand::new(["hermes", "--version"]))
        .await
        .unwrap();
    assert_eq!(hermes.exit_code, 0, "{hermes:?}");
    assert!(hermes.stdout.starts_with("Hermes Agent"), "{hermes:?}");

    vm.shutdown().await.unwrap();
}
