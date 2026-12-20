//! A POSIX shared memory object without a name. For development: it has no
//! seals and no huge pages.

use std::os::fd::OwnedFd;
use std::sync::atomic::{AtomicU32, Ordering};

use nix::fcntl::OFlag;
use nix::sys::mman::{MapFlags, shm_open, shm_unlink};
use nix::sys::stat::Mode;
use nix::unistd::ftruncate;
use oc_alloc::Page;

/// Shared; each page is faulted in at its first use.
pub(crate) const MAP_FLAGS: MapFlags = MapFlags::MAP_SHARED;

/// Makes the fd of a zeroed region of `len` bytes, which must be whole pages.
pub(crate) fn create(len: usize, page: Page) -> OwnedFd {
    /// Makes the name of each region of this process unique.
    static NEXT: AtomicU32 = AtomicU32::new(0);

    // Only base pages exist here.
    let Page::Base = page;

    let name = format!("/oc-shmem-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
    let fd = shm_open(
        name.as_str(),
        OFlag::O_RDWR | OFlag::O_CREAT | OFlag::O_EXCL,
        Mode::S_IRUSR | Mode::S_IWUSR,
    )
    .unwrap();
    // Remove the name; the fd keeps the region.
    shm_unlink(name.as_str()).unwrap();
    ftruncate(&fd, len as i64).unwrap();

    fd
}

/// Alias of [`create`] on macOS (no sealing support).
pub(crate) fn create_unsealed(len: usize, page: Page) -> OwnedFd {
    create(len, page)
}

/// No-op on macOS (development only; POSIX shm fds have no sealing or
/// `/proc/self/fd` reopen).
pub(crate) const fn into_readonly_fd(fd: OwnedFd) -> OwnedFd {
    fd
}
