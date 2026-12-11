//! Memory shared between processes through an fd: a sealed memfd on Linux, a
//! POSIX shared memory object on macOS.

use std::num::NonZeroUsize;
use std::os::fd::{AsFd, OwnedFd};
use std::ptr::NonNull;

use nix::errno::Errno;
use nix::sys::mman::{ProtFlags, mmap, munmap};
use nix::sys::stat::fstat;
use oc_alloc::Page;

#[cfg_attr(target_os = "linux", path = "linux.rs")]
#[cfg_attr(target_os = "macos", path = "macos.rs")]
mod os;

/// A mapping of a memory region that an fd shares between processes.
pub struct Shmem {
    ptr: NonNull<u8>,
    len: usize,
}

unsafe impl Send for Shmem {}

impl Shmem {
    /// Creates a zeroed region of `len` bytes, rounded up to whole pages.
    ///
    /// Returns the mapping and the fd that lets another process
    /// [`join`](Self::join) the region. The region cannot be resized.
    #[must_use]
    pub fn create(len: usize, page: Page) -> (Self, OwnedFd) {
        let fd = os::create(len.next_multiple_of(page.size()), page);

        (Self::join(&fd).unwrap(), fd)
    }

    /// Maps the region behind `fd`.
    ///
    /// On Linux, the kernel is asked to fault in all pages here. It can fault
    /// in fewer with no error.
    ///
    /// # Errors
    ///
    /// If `fstat` or `mmap` fails. `EINVAL` if the region is empty.
    pub fn join(fd: impl AsFd) -> std::io::Result<Self> {
        let len = NonZeroUsize::new(fstat(&fd)?.st_size as usize).ok_or(Errno::EINVAL)?;
        let ptr = unsafe {
            mmap(None, len, ProtFlags::PROT_READ | ProtFlags::PROT_WRITE, os::MAP_FLAGS, fd, 0)
        }?;

        Ok(Self { ptr: ptr.cast(), len: len.get() })
    }

    #[must_use]
    pub const fn as_ptr(&self) -> NonNull<u8> {
        self.ptr
    }

    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }
}

impl Drop for Shmem {
    fn drop(&mut self) {
        unsafe { munmap(self.ptr.cast(), self.len) }.unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_rounds_up() {
        let (shmem, _fd) = Shmem::create(1, Page::Base);

        assert_eq!(shmem.len(), Page::Base.size());
    }

    #[test]
    fn join_shares_memory() {
        let (creator, fd) = Shmem::create(4096, Page::Base);
        let joiner = Shmem::join(fd).unwrap();

        unsafe { creator.as_ptr().add(100).write(42) };

        assert_eq!(joiner.len(), creator.len());
        assert_eq!(unsafe { joiner.as_ptr().add(100).read() }, 42);
    }
}
