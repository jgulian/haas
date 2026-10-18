use std::path::Path;

use super::{Assets, GuestCommand, MicroVm, Shape};

const SHAPE: Shape = Shape {
    vcpus: 2,
    memory_mib: 2048,
};

/// The assets `src/harness/image/build.py` built in this checkout.
fn assets() -> Assets {
    Assets::load(&Path::new(env!("CARGO_MANIFEST_DIR")).join("target/harness/harness.json"))
        .unwrap()
}

#[tokio::test]
#[ignore = "requires KVM and src/harness/image/build.py"]
async fn real_firecracker_runs_codex_and_hermes() {
    let vm = MicroVm::boot(&assets(), SHAPE).await.unwrap();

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
