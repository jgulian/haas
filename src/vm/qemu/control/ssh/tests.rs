use anyhow::Result;

use super::forwarded_ssh_port;

#[test]
fn ssh_forward_port_is_read_from_usernet_table() -> Result<()> {
    let table = "Hub -1 (net0):
  Protocol[State]    FD  Source Address  Port   Dest. Address  Port RecvQ SendQ
  TCP[ESTABLISHED]   12       10.0.2.15 40000       10.0.2.2    22     0     0
  TCP[HOST_FORWARD]   8       127.0.0.1 34009       10.0.2.15    22     0     0
";
    assert_eq!(forwarded_ssh_port(table)?, 34009);
    assert!(forwarded_ssh_port("Hub -1 (net0):\n").is_err());

    Ok(())
}
