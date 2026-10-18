use super::*;

const GUEST: u32 = 1001;

fn inode(kind: InodeKind, mode: u32, uid: u32) -> Inode {
    Inode {
        kind,
        mode,
        uid,
        gid: uid,
        size: 7,
        ordinary: true,
    }
}

fn directory_inode() -> Inode {
    inode(InodeKind::Directory, 0o755, GUEST)
}

fn file_inode() -> Inode {
    inode(InodeKind::Regular, 0o644, GUEST)
}

fn path(path: &str) -> Names {
    names(path).unwrap()
}

fn pending(paths: &[&str]) -> PendingWrites {
    let mut pending = PendingWrites::default();
    for path in paths {
        pending.insert(path, format!("files/{path}"), 3);
    }
    pending
}

#[test]
fn only_plain_paths_below_the_workspace_have_names() {
    assert_eq!(path("a//b/c"), ["a", "b", "c"]);
    assert_eq!(path("/workspace/a"), ["a"]);
    assert_eq!(path("/workspace"), Vec::<String>::new());
    for path in [
        "",
        "/etc/passwd",
        "/workspaces/a",
        "a/",
        "./a",
        "a/../b",
        "a\nb",
        &"x".repeat(201),
    ] {
        assert_eq!(names(path), None, "{path:?}");
    }
}

#[test]
fn reads_follow_the_saved_disk() {
    let none = PendingWrites::default();
    let walk = [directory_inode(), directory_inode(), file_inode()];
    assert_eq!(none.read(&path("a/b"), &walk), Some(Read::Disk(7)));
    assert_eq!(
        none.read(&path("a/b/c"), &walk),
        Some(Read::Refused(FileError::NotDirectory))
    );
    assert_eq!(
        none.read(&path("a/c"), &walk[..2]),
        Some(Read::Refused(FileError::Missing))
    );
    assert_eq!(
        none.read(&path("a/c/d"), &walk[..2]),
        Some(Read::Refused(FileError::Missing))
    );
    assert_eq!(
        none.read(&path("a"), &walk[..2]),
        Some(Read::Refused(FileError::IsDirectory))
    );
    let fifo = [directory_inode(), inode(InodeKind::Other, 0o644, GUEST)];
    assert_eq!(
        none.read(&path("f"), &fifo),
        Some(Read::Refused(FileError::NotRegularFile))
    );
}

#[test]
fn reads_refuse_as_the_permissions_say() {
    let none = PendingWrites::default();
    let closed = [inode(InodeKind::Directory, 0o700, 0), file_inode()];
    assert_eq!(
        none.read(&path("a"), &closed[..1]),
        Some(Read::Refused(FileError::SearchDenied)),
        "searching comes before finding"
    );
    let unreadable = [directory_inode(), inode(InodeKind::Regular, 0o600, 0)];
    assert_eq!(
        none.read(&path("a"), &unreadable),
        Some(Read::Refused(FileError::PermissionDenied))
    );
    let directory = [directory_inode(), inode(InodeKind::Directory, 0o700, 0)];
    assert_eq!(
        none.read(&path("a"), &directory),
        Some(Read::Refused(FileError::IsDirectory)),
        "a directory is refused before it is opened"
    );
}

#[test]
fn reads_leave_to_the_guest_what_only_it_knows() {
    let none = PendingWrites::default();
    let link = [directory_inode(), inode(InodeKind::Symlink, 0o777, GUEST)];
    assert_eq!(none.read(&path("l"), &link), None);
    assert_eq!(none.read(&path("l/x"), &link), None);
    let group = [directory_inode(), inode(InodeKind::Regular, 0o640, 0)];
    assert_eq!(none.read(&path("a"), &group), None);
    let immutable = [
        directory_inode(),
        Inode {
            ordinary: false,
            ..file_inode()
        },
    ];
    assert_eq!(none.read(&path("a"), &immutable), None);
}

#[test]
fn reads_find_pending_writes_first() {
    let pending = pending(&["a", "new/deep/file"]);
    let walk = [directory_inode(), file_inode()];
    assert_eq!(
        pending.read(&path("a"), &walk),
        Some(Read::Pending(PendingFile {
            key: "files/a".into(),
            size: 3,
        }))
    );
    let root = [directory_inode()];
    assert_eq!(
        pending.read(&path("new/deep/file"), &root),
        Some(Read::Pending(PendingFile {
            key: "files/new/deep/file".into(),
            size: 3,
        }))
    );
    assert_eq!(
        pending.read(&path("new/deep"), &root),
        Some(Read::Refused(FileError::IsDirectory))
    );
    assert_eq!(
        pending.read(&path("new/other"), &root),
        Some(Read::Refused(FileError::Missing))
    );
    assert_eq!(
        pending.read(&path("a/x"), &walk),
        Some(Read::Refused(FileError::NotDirectory))
    );
}

#[test]
fn writes_create_missing_directories_and_replace_files() {
    let none = PendingWrites::default();
    let root = [directory_inode()];
    assert_eq!(none.write(&path("a/b/c"), &root), Some(Ok(())));
    let walk = [directory_inode(), directory_inode(), file_inode()];
    assert_eq!(none.write(&path("a/b"), &walk), Some(Ok(())));
    assert_eq!(
        none.write(&path("a/b/c"), &walk),
        Some(Err(FileError::NotDirectory))
    );
    assert_eq!(
        none.write(&path("a"), &walk),
        Some(Err(FileError::IsDirectory))
    );
    assert_eq!(
        none.write(&path("/workspace"), &root),
        Some(Err(FileError::IsDirectory))
    );
    let pending = pending(&["new/file"]);
    assert_eq!(
        pending.write(&path("new"), &root),
        Some(Err(FileError::IsDirectory))
    );
    assert_eq!(pending.write(&path("new/file"), &root), Some(Ok(())));
    assert_eq!(
        pending.write(&path("new/file/x"), &root),
        Some(Err(FileError::NotDirectory))
    );
}

#[test]
fn writes_need_a_writable_directory() {
    let none = PendingWrites::default();
    let locked = [directory_inode(), inode(InodeKind::Directory, 0o755, 0)];
    assert_eq!(
        none.write(&path("a/new"), &locked),
        Some(Err(FileError::PermissionDenied))
    );
    assert_eq!(
        none.write(&path("a/new/deeper"), &locked),
        Some(Err(FileError::PermissionDenied)),
        "creating a directory in it is refused too"
    );
    assert_eq!(
        none.write(&path("a"), &locked),
        Some(Err(FileError::IsDirectory)),
        "a directory is refused before the write is staged"
    );
    let closed = [directory_inode(), inode(InodeKind::Directory, 0o700, 0)];
    assert_eq!(none.write(&path("a/new"), &closed), None);
}

#[test]
fn writes_leave_to_the_guest_what_only_it_knows() {
    let none = PendingWrites::default();
    let link = [directory_inode(), inode(InodeKind::Symlink, 0o777, GUEST)];
    assert_eq!(none.write(&path("l"), &link), None);
    assert_eq!(none.write(&path("l/x"), &link), None);
    let sticky = [
        inode(InodeKind::Directory, 0o1777, GUEST),
        inode(InodeKind::Regular, 0o666, 0),
    ];
    assert_eq!(none.write(&path("a"), &sticky), None);
    let write_only = [directory_inode(), inode(InodeKind::Regular, 0o200, GUEST)];
    assert_eq!(none.write(&path("a"), &write_only), None);
    let fifo = [directory_inode(), inode(InodeKind::Other, 0o666, GUEST)];
    assert_eq!(none.write(&path("a"), &fifo), None);
    let group = [
        directory_inode(),
        Inode {
            gid: 0,
            ..inode(InodeKind::Directory, 0o775, 0)
        },
    ];
    assert_eq!(none.write(&path("a/new"), &group), None);
}

#[test]
fn writes_fit_only_with_room_to_spare() {
    let pending = pending(&["a", "b"]);
    let free = |bytes, inodes| FreeSpace { bytes, inodes };
    assert!(pending.fits(free(SPACE_MARGIN + 10, INODE_MARGIN + 3), 4));
    assert!(!pending.fits(free(SPACE_MARGIN + 9, INODE_MARGIN + 3), 4));
    assert!(!pending.fits(free(SPACE_MARGIN + 10, INODE_MARGIN + 2), 4));
}
