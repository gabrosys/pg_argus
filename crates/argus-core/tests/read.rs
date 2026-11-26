//! Tests of the file reader (design section 5): the checks of query files.
//!
//! A test cannot give a file another owner, so the foreign owner is a fake:
//! the expected owner passed to the reader is a uid that is neither ours nor
//! root's.
#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use argus_core::read::{MAX_FILE_SIZE, ReadError, open_query_file, read_query_file};
use rustix::fs::{CWD, FileType, Mode, mknodat};

fn scratch(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("read")
        .join(name);
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    chmod(&dir, 0o755);
    dir
}

fn chmod(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

fn file(dir: &Path, name: &str, content: &[u8], mode: u32) -> PathBuf {
    let path = dir.join(name);
    fs::write(&path, content).unwrap();
    chmod(&path, mode);
    path
}

fn me() -> u32 {
    rustix::process::geteuid().as_raw()
}

fn refused(path: &Path, owner: u32) -> ReadError {
    match read_query_file(path, owner) {
        Ok(_) => panic!("{} was accepted", path.display()),
        Err(e) => e,
    }
}

#[test]
fn query_file_checks() {
    let dir = scratch("checks");
    let mib = usize::try_from(MAX_FILE_SIZE).unwrap();

    for mode in [0o664, 0o646] {
        let p = file(&dir, &format!("w{mode:o}.yaml"), b"q: {}\n", mode);
        assert!(
            matches!(refused(&p, me()), ReadError::Writable { .. }),
            "{mode:o}"
        );
    }

    let p = file(&dir, "foreign.yaml", b"q: {}\n", 0o644);
    let fake = me().wrapping_add(1).max(1);
    assert!(matches!(refused(&p, fake), ReadError::Owner { .. }));

    for mode in [0o775, 0o757] {
        let open = dir.join(format!("d{mode:o}"));
        fs::create_dir(&open).unwrap();
        let p = file(&open, "q.yaml", b"q: {}\n", 0o644);
        chmod(&open, mode);
        assert!(
            matches!(refused(&p, me()), ReadError::DirWritable { .. }),
            "{mode:o}"
        );
    }

    let fifo = dir.join("fifo.yaml");
    mknodat(CWD, &fifo, FileType::Fifo, Mode::from_raw_mode(0o644), 0).unwrap();
    let asked = Instant::now();
    assert!(matches!(refused(&fifo, me()), ReadError::NotRegular));
    assert!(asked.elapsed() < Duration::from_secs(1));

    let sub = dir.join("sub.yaml");
    fs::create_dir(&sub).unwrap();
    chmod(&sub, 0o755);
    assert!(matches!(refused(&sub, me()), ReadError::NotRegular));

    let p = file(&dir, "big.yaml", &vec![b'#'; mib + 1], 0o644);
    assert!(matches!(refused(&p, me()), ReadError::TooLarge));

    // Exactly the limit at the fstat, one byte more by the read.
    let p = file(&dir, "grows.yaml", &vec![b'#'; mib], 0o644);
    let mut opened = open_query_file(&p, me()).unwrap();
    assert_eq!(opened.status().size, MAX_FILE_SIZE);
    OpenOptions::new()
        .append(true)
        .open(&p)
        .unwrap()
        .write_all(b"#")
        .unwrap();
    assert!(matches!(opened.read(), Err(ReadError::TooLarge)));

    // The layout of a projected volume: the name, a link through `..data`,
    // and the file in a timestamped directory.
    let volume = dir.join("volume");
    let stamped = volume.join("..2026_11_26_20_00_00.1");
    fs::create_dir_all(&stamped).unwrap();
    chmod(&volume, 0o755);
    chmod(&stamped, 0o755);
    let real = file(&stamped, "queries.yaml", b"q: {}\n", 0o644);
    symlink("..2026_11_26_20_00_00.1", volume.join("..data")).unwrap();
    symlink("..data/queries.yaml", volume.join("queries.yaml")).unwrap();
    let read = read_query_file(&volume.join("queries.yaml"), me()).unwrap();
    assert_eq!(read.content, b"q: {}\n");
    let meta = fs::metadata(&real).unwrap();
    assert_eq!(read.before.ino, meta.ino());
    assert_eq!(read.before.size, 6);
    assert_eq!(read.before.mode & 0o7777, 0o644);
    assert_eq!(read.before.dir_mode & 0o7777, 0o755);
    assert_eq!(read.before.uid, me());
    assert_eq!(read.before.dir_uid, me());
    assert_eq!(read.before.mtime_nsec, meta.mtime_nsec());
    assert_eq!(read.before, read.after);
}
