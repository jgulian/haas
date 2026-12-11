/// Output collected from a guest command and its exit code once all output is
/// drained.
#[derive(Debug, PartialEq, Eq)]
pub struct Io {
    pub output: Vec<u8>,
    pub exit: Option<i32>,
}

/// Why the guest program refused a request, such as a missing binary or unknown
/// command ID.
#[derive(Debug, PartialEq, Eq)]
pub struct Refused(pub String);
