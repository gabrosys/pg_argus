//! Close-on-exec for every descriptor above 2 (design section 9.1): one that
//! the postmaster inherited, or another library opened, would reach a child.

use std::fs;
use std::io;
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Method {
    CloseRange,
    Listing,
}

const FIRST: u32 = 3;

pub(crate) fn close_on_exec() -> Result<Method, String> {
    if let Some(result) = crate::hooks::exporter::close_on_exec() {
        return result;
    }
    close_on_exec_with(close_range, Path::new("/proc/self/fd"))
}

/// The system call and the listing are parameters, so that a test can make
/// each fail.
pub(crate) fn close_on_exec_with(
    close_range: fn() -> io::Result<()>,
    listing: &Path,
) -> Result<Method, String> {
    let Err(first) = close_range() else {
        return Ok(Method::CloseRange);
    };
    by_listing(listing).map(|()| Method::Listing).map_err(|e| {
        format!(
            "could not set close-on-exec on the file descriptors: close_range failed: {}; could not read \"{}\": {}",
            os_text(&first),
            listing.display(),
            os_text(&e)
        )
    })
}

/// As PostgreSQL's `%m` gives it, without Rust's "(os error N)".
pub(crate) fn os_text(error: &io::Error) -> String {
    let Some(code) = error.raw_os_error() else {
        return error.to_string();
    };
    // SAFETY: the process has one thread, so the string that strerror
    // returns is not overwritten before it is copied here; it is a
    // NUL-terminated string that the C library owns.
    unsafe {
        std::ffi::CStr::from_ptr(libc::strerror(code))
            .to_string_lossy()
            .into_owned()
    }
}

/// Through `libc`: rustix 1.1.6 has no `close_range`.
pub(crate) fn close_range() -> io::Result<()> {
    // SAFETY: close_range only changes the flags of this process's
    // descriptors and reads no memory.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_close_range,
            FIRST,
            u32::MAX,
            libc::CLOSE_RANGE_CLOEXEC,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn by_listing(listing: &Path) -> io::Result<()> {
    for entry in fs::read_dir(listing)? {
        let name = entry?.file_name();
        let Some(fd) = name.to_str().and_then(|n| n.parse::<i32>().ok()) else {
            continue;
        };
        if fd < 3 {
            continue;
        }
        // SAFETY: F_GETFD and F_SETFD read and write the flags of a number;
        // a number that is not open fails with EBADF and changes nothing.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        if flags < 0 {
            return Err(io::Error::last_os_error());
        }
        if flags & libc::FD_CLOEXEC == 0 {
            // SAFETY: as above.
            if unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) } < 0 {
                return Err(io::Error::last_os_error());
            }
        }
    }
    Ok(())
}
