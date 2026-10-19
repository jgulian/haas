use super::*;

const DIRECTORY: &str = "\
Inode: 13   Type: directory    Mode:  1775   Flags: 0x80000
Generation: 0    Version: 0x00000000:00000000
User:  1001   Group:  1001   Project:     0   Size: 4096
File ACL: 0
Links: 3   Blockcount: 8
";

const DEVICE: &str = "\
Inode: 17   Type: character special    Mode:  0660   Flags: 0x0
Generation: 0    Version: 0x00000000:00000000
User:     0   Group:     5   Project:     0   Size: 0
File ACL: 0
";

const IMMUTABLE: &str = "\
Inode: 15   Type: regular    Mode:  0644   Flags: 0x80010
Generation: 0    Version: 0x00000000:00000000
User:  1001   Group:  1001   Project:     0   Size: 3
File ACL: 0
";

const ATTRIBUTES: &str = "\
Inode: 15   Type: regular    Mode:  0644   Flags: 0x80000
Generation: 0    Version: 0x00000000:00000000
User:  1001   Group:  1001   Project:     0   Size: 5000000000
File ACL: 0
Extended attributes:
  system.posix_acl_access (28) = 01 00 00 00
";

fn inode(mode: u32, uid: u32, gid: u32) -> Inode {
    Inode {
        kind: InodeKind::Regular,
        mode,
        uid,
        gid,
        size: 0,
        ordinary: true,
    }
}

#[test]
fn parses_stat_reports() {
    assert_eq!(
        Inode::parse(DIRECTORY).unwrap(),
        Inode {
            kind: InodeKind::Directory,
            mode: 0o1775,
            uid: 1001,
            gid: 1001,
            size: 4096,
            ordinary: true,
        }
    );
    let device = Inode::parse(DEVICE).unwrap();
    assert_eq!(
        (device.kind, device.uid, device.gid),
        (InodeKind::Other, 0, 5)
    );
    assert!(!Inode::parse(IMMUTABLE).unwrap().ordinary);
    let attributes = Inode::parse(ATTRIBUTES).unwrap();
    assert_eq!(attributes.size, 5_000_000_000);
    assert!(!attributes.ordinary);
    assert!(Inode::parse("Inode: 2   Type: regular").is_err());
}

#[test]
fn access_follows_owner_then_group_then_others() {
    // The owner's bits decide for the owner, even when others may do more.
    assert_eq!(inode(0o077, GUEST_UID, 0).allows(Access::Read), Some(false));
    assert_eq!(inode(0o400, GUEST_UID, 0).allows(Access::Read), Some(true));
    assert_eq!(inode(0o020, 0, GUEST_GID).allows(Access::Write), Some(true));
    assert_eq!(
        inode(0o701, 0, GUEST_GID).allows(Access::Search),
        Some(false)
    );
    assert_eq!(inode(0o755, 0, 0).allows(Access::Search), Some(true));
    assert_eq!(inode(0o700, 0, 0).allows(Access::Read), Some(false));
    // Whether the user is in some other group only the guest knows.
    assert_eq!(inode(0o740, 0, 0).allows(Access::Read), None);
}

#[test]
fn free_space_leaves_out_root_reserved_blocks() {
    let report = "\
Inode count:              16384
Block count:              16384
Reserved block count:     819
Free blocks:              14284
Free inodes:              16367
Block size:               4096
";
    assert_eq!(
        FreeSpace::parse(report).unwrap(),
        FreeSpace {
            bytes: (14284 - 819) * 4096,
            inodes: 16367,
        }
    );
    assert!(FreeSpace::parse("Free blocks: 1").is_err());
}
