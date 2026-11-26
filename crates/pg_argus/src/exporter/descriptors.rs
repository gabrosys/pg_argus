//! Close-on-exec for every descriptor above 2 (design section 9.1).
//!
//! PostgreSQL opens its own descriptors close-on-exec, but one that the
//! postmaster inherited from its starter, or that another library opened,
//! may not be, and a lookup child would inherit it. `close_range` with
//! `CLOSE_RANGE_CLOEXEC` (Linux 5.11) sets the flag on all of them in one
//! call; when it fails, with ENOSYS or EPERM for example, the flag is set
//! with `fcntl` on each descriptor listed in `/proc/self/fd`. rustix 1.1.6 has
//! no `close_range`, so this calls the system call through `libc`.

use std::fs;
use std::io;
use std::path::Path;

/// How the flags were set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Method {
    /// One `close_range` call.
    CloseRange,
    /// `fcntl` on each listed descriptor, after `close_range` failed.
    Listing,
}

/// The first descriptor that is not standard input, output or error.
const FIRST: u32 = 3;

/// Sets close-on-exec on every descriptor above 2.
///
/// # Errors
///
/// The text for the log when both ways failed: the listing could not be
/// read or one `fcntl` failed. No lookup child starts then.
pub(crate) fn close_on_exec() -> Result<Method, String> {
    #[cfg(feature = "test-hooks")]
    if let Some(result) = crate::test_hooks::exporter::close_on_exec() {
        return result;
    }
    close_on_exec_with(close_range, Path::new("/proc/self/fd"))
}

/// [`close_on_exec`] with the system call and the directory of the listing
/// given, so that a test can make each fail.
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

/// The text of an error as PostgreSQL's `%m` gives it: `strerror` alone,
/// without the "(os error N)" of Rust.
pub(crate) fn os_text(error: &io::Error) -> String {
    let Some(code) = error.raw_os_error() else {
        return error.to_string();
    };
    // SAFETY: the process has one thread, so the string that strerror
    // returns is not overwritten before it is copied here; it is a
    // NUL-terminated string that the C library owns.
    unsafe {
        let text = libc::strerror(code);
        if text.is_null() {
            return error.to_string();
        }
        std::ffi::CStr::from_ptr(text)
            .to_string_lossy()
            .into_owned()
    }
}

/// `close_range(3, ~0, CLOSE_RANGE_CLOEXEC)`.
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

/// Sets the flag on each descriptor above 2 that `listing` names.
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
