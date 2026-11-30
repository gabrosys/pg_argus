//! The reader of query files and of the TLS files (design sections 5 and
//! 9.4). Every file is opened with `O_NONBLOCK` and checked on the open
//! descriptor, so that a FIFO cannot hold the caller up and the file read is
//! the file checked.

use std::fmt;
use std::fs::{File, Metadata};
use std::io::{self, Read};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use rustix::fs::{Mode, OFlags};
use zeroize::Zeroizing;

/// The largest file the reader accepts, in bytes.
pub const MAX_FILE_SIZE: u64 = 1 << 20;

/// Why a file is refused.
#[derive(Debug)]
#[non_exhaustive]
pub enum ReadError {
    /// The file or its directory cannot be resolved, opened, examined or read.
    Io(io::Error),
    /// The file is not a regular file.
    NotRegular,
    /// The file holds more than [`MAX_FILE_SIZE`] bytes.
    TooLarge,
    /// The query file belongs to neither the server's OS user nor root.
    Owner {
        /// The owner of the file.
        uid: u32,
    },
    /// The group or other users can write the query file.
    Writable {
        /// The mode of the file.
        mode: u32,
    },
    /// The directory of the query file belongs to neither the server's OS
    /// user nor root.
    DirOwner {
        /// The owner of the directory.
        uid: u32,
    },
    /// The group or other users can write the directory of the query file.
    DirWritable {
        /// The mode of the directory.
        mode: u32,
    },
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => e.fmt(f),
            Self::NotRegular => f.write_str("not a regular file"),
            Self::TooLarge => write!(f, "larger than {MAX_FILE_SIZE} bytes"),
            Self::Owner { uid } => write!(f, "owned by uid {uid}"),
            Self::Writable { mode } => write!(f, "writable by others (mode {mode:o})"),
            Self::DirOwner { uid } => write!(f, "directory owned by uid {uid}"),
            Self::DirWritable { mode } => {
                write!(f, "directory writable by others (mode {mode:o})")
            }
        }
    }
}

impl std::error::Error for ReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for ReadError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// The status of an open file and of its directory, as `fstat` gave them:
/// what the change detection of section 6.5 compares.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(missing_docs, reason = "the fields of `struct stat`")]
pub struct FileStatus {
    pub dev: u64,
    pub ino: u64,
    pub size: u64,
    pub mtime_sec: i64,
    pub mtime_nsec: i64,
    pub ctime_sec: i64,
    pub ctime_nsec: i64,
    pub uid: u32,
    pub mode: u32,
    pub dir_uid: u32,
    pub dir_mode: u32,
}

impl FileStatus {
    fn new(file: &Metadata, dir: &Metadata) -> Self {
        Self {
            dev: file.dev(),
            ino: file.ino(),
            size: file.size(),
            mtime_sec: file.mtime(),
            mtime_nsec: file.mtime_nsec(),
            ctime_sec: file.ctime(),
            ctime_nsec: file.ctime_nsec(),
            uid: file.uid(),
            mode: file.mode(),
            dir_uid: dir.uid(),
            dir_mode: dir.mode(),
        }
    }
}

/// A file that passed the checks, open and not read yet.
#[derive(Debug)]
pub struct Opened {
    file: File,
    status: FileStatus,
}

impl Opened {
    /// The status at the open.
    #[must_use]
    pub fn status(&self) -> &FileStatus {
        &self.status
    }

    /// The status now, by `fstat` of the open file; the directory fields are
    /// those of the open.
    pub fn fstat(&self) -> io::Result<FileStatus> {
        let file = self.file.metadata()?;
        Ok(FileStatus {
            dir_uid: self.status.dir_uid,
            dir_mode: self.status.dir_mode,
            ..FileStatus::new(&file, &file)
        })
    }

    /// The content, refused when the file has grown past the limit since the
    /// open.
    pub fn read(&mut self) -> Result<Vec<u8>, ReadError> {
        let mut content = Vec::new();
        self.read_into(&mut content)?;
        Ok(content)
    }

    /// The content of a file that holds a secret, in a buffer wiped when it
    /// is dropped. The buffer is sized from the open, so that it does not
    /// grow and leave a copy behind unless the file grew.
    pub fn read_secret(&mut self) -> Result<Zeroizing<Vec<u8>>, ReadError> {
        let size = self.status.size.min(MAX_FILE_SIZE).saturating_add(1);
        let mut content = Zeroizing::new(Vec::with_capacity(
            usize::try_from(size).unwrap_or_default(),
        ));
        self.read_into(&mut content)?;
        Ok(content)
    }

    fn read_into(&mut self, content: &mut Vec<u8>) -> Result<(), ReadError> {
        (&self.file)
            .take(MAX_FILE_SIZE.saturating_add(1))
            .read_to_end(content)?;
        if content.len() as u64 > MAX_FILE_SIZE {
            return Err(ReadError::TooLarge);
        }
        Ok(())
    }
}

/// A query file read, with its status before and after the read.
#[derive(Debug)]
pub struct QueryFile {
    /// The content.
    pub content: Vec<u8>,
    /// The status before the read.
    pub before: FileStatus,
    /// The status after the read.
    pub after: FileStatus,
}

/// The owner a query file must have besides root: the effective uid of the
/// process, which is the server's OS user.
#[must_use]
pub fn server_owner() -> u32 {
    rustix::process::geteuid().as_raw()
}

/// Opens a query file with the checks of section 5: `owner` (see
/// [`server_owner`]) or root owns the file and its directory, and neither can
/// be written by the group or other users.
pub fn open_query_file(path: &Path, owner: u32) -> Result<Opened, ReadError> {
    let opened = open_checked(path)?;
    check_query_file(&opened.status, owner)?;
    Ok(opened)
}

/// The owner and mode tests of [`open_query_file`] on the status of an open
/// file: `owner` or root owns the file and its directory, and neither can be
/// written by the group or other users.
pub fn check_query_file(s: &FileStatus, owner: u32) -> Result<(), ReadError> {
    let owned = |uid: u32| uid == owner || uid == 0;
    if !owned(s.uid) {
        return Err(ReadError::Owner { uid: s.uid });
    }
    if s.mode & 0o022 != 0 {
        return Err(ReadError::Writable { mode: s.mode });
    }
    if !owned(s.dir_uid) {
        return Err(ReadError::DirOwner { uid: s.dir_uid });
    }
    if s.dir_mode & 0o022 != 0 {
        return Err(ReadError::DirWritable { mode: s.dir_mode });
    }
    Ok(())
}

/// Opens, checks and reads a query file (see [`open_query_file`]).
pub fn read_query_file(path: &Path, owner: u32) -> Result<QueryFile, ReadError> {
    let mut opened = open_query_file(path, owner)?;
    let content = opened.read()?;
    let after = opened.fstat()?;
    Ok(QueryFile {
        content,
        before: opened.status,
        after,
    })
}

/// Opens a file that is not a query file: a regular file of at most
/// [`MAX_FILE_SIZE`] bytes, whoever owns it.
pub fn open_file(path: &Path) -> Result<Opened, ReadError> {
    open_checked(path)
}

/// Reads a file that is not a query file (see [`open_file`]).
pub fn read_file(path: &Path) -> Result<Vec<u8>, ReadError> {
    open_checked(path)?.read()
}

/// Reads a file that holds a secret, as [`read_file`] does, into a buffer
/// wiped when it is dropped. Other copies of the key, such as the one that
/// rustls keeps, are not wiped.
pub fn read_secret_file(path: &Path) -> Result<Zeroizing<Vec<u8>>, ReadError> {
    open_checked(path)?.read_secret()
}

/// Resolves the links, then `fstat` of the directory, `openat` of the name
/// and `fstat` of the file, with the type and size tests.
fn open_checked(path: &Path) -> Result<Opened, ReadError> {
    let real = std::fs::canonicalize(path)?;
    let (Some(dir_path), Some(name)) = (real.parent(), real.file_name()) else {
        // Only `/` has no parent.
        return Err(ReadError::NotRegular);
    };
    let dir = File::from(
        rustix::fs::open(
            dir_path,
            OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(io::Error::from)?,
    );
    let dir_meta = dir.metadata()?;
    let file = File::from(
        rustix::fs::openat(
            &dir,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(io::Error::from)?,
    );
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(ReadError::NotRegular);
    }
    if meta.size() > MAX_FILE_SIZE {
        return Err(ReadError::TooLarge);
    }
    Ok(Opened {
        file,
        status: FileStatus::new(&meta, &dir_meta),
    })
}
