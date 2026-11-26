//! The query files of the launcher through the checked reader (design
//! section 5).

use std::ffi::OsString;
use std::io::ErrorKind;
use std::path::Path;

use argus_core::files::{Fs, FsError, Read, Status};
use argus_core::read::{self, FileStatus, ReadError};

pub(crate) struct Disk;

fn failed(error: &ReadError) -> FsError {
    match error {
        ReadError::Io(e) if e.kind() == ErrorKind::NotFound => FsError::Missing,
        e => FsError::Failed(e.to_string()),
    }
}

fn status(s: &FileStatus) -> Status {
    Status {
        size: s.size,
        mtime: (s.mtime_sec, s.mtime_nsec),
        ctime: (s.ctime_sec, s.ctime_nsec),
        ino: s.ino,
        uid: s.uid,
        mode: s.mode,
        dir_uid: s.dir_uid,
        dir_mode: s.dir_mode,
    }
}

impl Fs for Disk {
    fn status(&mut self, path: &Path) -> Result<Status, FsError> {
        read::open_file(path)
            .map(|opened| status(opened.status()))
            .map_err(|e| failed(&e))
    }

    fn read(&mut self, path: &Path) -> Result<Read, FsError> {
        let file = read::read_query_file(path, read::server_owner()).map_err(|e| failed(&e))?;
        Ok(Read {
            before: status(&file.before),
            bytes: file.content,
            after: status(&file.after),
        })
    }

    fn list(&mut self, dir: &Path) -> Result<Vec<OsString>, FsError> {
        let fail = |e: std::io::Error| failed(&ReadError::Io(e));
        std::fs::read_dir(dir)
            .map_err(fail)?
            .map(|entry| entry.map(|e| e.file_name()).map_err(fail))
            .collect()
    }
}
