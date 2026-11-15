use codex::ExecServerProgram;
use domain::capabilities::list::Capabilities;

/// Adds what a session's agent needs in its workspace: Codex's exec server.
pub fn configure_workspace(_session: i64, capabilities: &mut Capabilities) {
    capabilities.add(ExecServerProgram::default());
}
