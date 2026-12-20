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

/// A read-write mapping of a memory region that an fd shares between processes.
pub struct ShmemRw {
    ptr: NonNull<u8>,
    len: usize,
}

unsafe impl Send for ShmemRw {}

impl ShmemRw {
    /// Creates a zeroed region of `len` bytes, rounded up to whole pages.
    ///
    /// Returns the mapping and the fd that lets another process
    /// [`join`](Self::join) or [`ShmemRo::join`] the region. The region cannot
    /// be resized.
    #[must_use]
    pub fn create(len: usize, page: Page) -> (Self, OwnedFd) {
        let fd = os::create(len.next_multiple_of(page.size()), page);

        (Self::join(&fd).unwrap(), fd)
    }

    /// Creates a zeroed region of `len` bytes, rounded up to whole pages, and
    /// returns a read-write mapping alongside a read-only fd.
    ///
    /// On Linux, the region is sealed against future writes and the returned fd
    /// is opened read-only, so recipients can only map it via [`ShmemRo::join`]
    /// and cannot mutate it through [`Self::join`] or `write(2)`/`pwrite(2)`.
    /// The creator's existing [`Self`] mapping remains writable. On macOS
    /// (development only), the returned fd is not read-only.
    #[must_use]
    pub fn create_ro_fd(len: usize, page: Page) -> (Self, OwnedFd) {
        let fd = os::create_unsealed(len.next_multiple_of(page.size()), page);
        let shmem = Self::join(&fd).unwrap();

        (shmem, os::into_readonly_fd(fd))
    }

    /// Maps the region behind `fd` read-write.
    ///
    /// On Linux, the kernel is asked to fault in all pages here. It can fault
    /// in fewer with no error.
    ///
    /// # Errors
    ///
    /// If `fstat` or `mmap` fails. `EINVAL` if the region is empty.
    pub fn join(fd: impl AsFd) -> std::io::Result<Self> {
        let (ptr, len) = map(fd, ProtFlags::PROT_READ | ProtFlags::PROT_WRITE)?;

        Ok(Self { ptr, len })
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

impl Drop for ShmemRw {
    fn drop(&mut self) {
        unsafe { munmap(self.ptr.cast(), self.len) }.unwrap();
    }
}

/// A read-only mapping of a memory region that an fd shares between processes.
pub struct ShmemRo {
    ptr: NonNull<u8>,
    len: usize,
}

unsafe impl Send for ShmemRo {}

impl ShmemRo {
    /// Maps the region behind `fd` read-only.
    ///
    /// On Linux, the kernel is asked to fault in all pages here. It can fault
    /// in fewer with no error.
    ///
    /// # Errors
    ///
    /// If `fstat` or `mmap` fails. `EINVAL` if the region is empty.
    pub fn join(fd: impl AsFd) -> std::io::Result<Self> {
        let (ptr, len) = map(fd, ProtFlags::PROT_READ)?;

        Ok(Self { ptr, len })
    }

    #[must_use]
    pub const fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr().cast_const()
    }

    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }
}

impl Drop for ShmemRo {
    fn drop(&mut self) {
        unsafe { munmap(self.ptr.cast(), self.len) }.unwrap();
    }
}

/// Maps the region behind `fd` with `prot`.
fn map(fd: impl AsFd, prot: ProtFlags) -> std::io::Result<(NonNull<u8>, usize)> {
    let len = NonZeroUsize::new(fstat(&fd)?.st_size as usize).ok_or(Errno::EINVAL)?;
    let ptr = unsafe { mmap(None, len, prot, os::MAP_FLAGS, fd, 0) }?;

    Ok((ptr.cast(), len.get()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_rounds_up() {
        let (shmem, _fd) = ShmemRw::create(1, Page::Base);

        assert_eq!(shmem.len(), Page::Base.size());
    }

    #[test]
    fn join_shares_memory() {
        let (creator, fd) = ShmemRw::create(4096, Page::Base);
        let joiner = ShmemRw::join(fd).unwrap();

        unsafe { creator.as_ptr().add(100).write(42) };

        assert_eq!(joiner.len(), creator.len());
        assert_eq!(unsafe { joiner.as_ptr().add(100).read() }, 42);
    }

    #[test]
    fn join_readonly_shares_memory() {
        let (creator, fd) = ShmemRw::create(4096, Page::Base);
        let reader = ShmemRo::join(fd).unwrap();

        unsafe { creator.as_ptr().add(100).write(77) };

        assert_eq!(reader.len(), creator.len());
        assert_eq!(unsafe { reader.as_ptr().add(100).read() }, 77);
    }
}
