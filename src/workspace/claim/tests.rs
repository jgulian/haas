// Leasing: a lease another worker took first isn't run, and a lost lease kills the VM unsaved.
// A new workspace: fetch the source, boot, run the setup script, then ask for a checkpoint.
// A capability request: if the VM is offline, record the boot, restart, and hand it over again.
// A guest failure: a capability's guest fault, or QEMU exiting, asks for a checkpoint with freeze.
// A workspace checkpoint: wait for running requests, upload the save, then resume at T or freeze.
// A workspace restore: kill any running VM, restore paused, say loaded, resume at T, and resend.
// A delete files request: delete the saves up to n, and remove the host files up to n.
