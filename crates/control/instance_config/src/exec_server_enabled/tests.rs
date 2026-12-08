use crate::CapabilitiesConfig;
use codex::exec_server::ExecServerConfig;

#[test]
fn an_exec_server_is_still_there_after_its_capabilities_are_stored_as_json() {
    // Setup
    let capabilities = CapabilitiesConfig {
        codex_exec_server: Some(ExecServerConfig),
        ..CapabilitiesConfig::default()
    };

    // Execution
    let stored = serde_json::to_string(&capabilities).unwrap();
    let read_back: CapabilitiesConfig = serde_json::from_str(&stored).unwrap();

    // Checks
    assert_eq!(read_back, capabilities);
}
