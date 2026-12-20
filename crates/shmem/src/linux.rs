//! A sealed memfd.

use std::os::fd::{AsRawFd, OwnedFd};

use nix::fcntl::{FcntlArg, OFlag, SealFlag, fcntl, open};
use nix::sys::memfd::{MFdFlags, memfd_create};
use nix::sys::mman::MapFlags;
use nix::sys::stat::Mode;
use nix::unistd::ftruncate;
use oc_alloc::Page;

/// Shared; asks the kernel to fault in all pages at the map.
pub(crate) const MAP_FLAGS: MapFlags = MapFlags::MAP_SHARED.union(MapFlags::MAP_POPULATE);

/// Makes the fd of a zeroed region of `len` bytes, which must be whole pages.
/// The region cannot be resized, and seals are finalized.
pub(crate) fn create(len: usize, page: Page) -> OwnedFd {
    let fd = create_unsealed(len, page);
    fcntl(&fd, FcntlArg::F_ADD_SEALS(SealFlag::F_SEAL_SEAL)).unwrap();

    fd
}

/// Makes the fd of a zeroed region of `len` bytes, sealed against resizing
/// (`F_SEAL_SHRINK | F_SEAL_GROW`) but still accepting further seals until
/// finalized by [`create`] or [`into_readonly_fd`].
pub(crate) fn create_unsealed(len: usize, page: Page) -> OwnedFd {
    let flags = match page {
        Page::Base => MFdFlags::empty(),
        Page::Mib2 => MFdFlags::MFD_HUGETLB | MFdFlags::MFD_HUGE_2MB,
        Page::Gib1 => MFdFlags::MFD_HUGETLB | MFdFlags::MFD_HUGE_1GB,
    };
    let fd = memfd_create("oc-shmem", MFdFlags::MFD_CLOEXEC | MFdFlags::MFD_ALLOW_SEALING | flags)
        .unwrap();
    ftruncate(&fd, len as i64).unwrap();
    fcntl(&fd, FcntlArg::F_ADD_SEALS(SealFlag::F_SEAL_SHRINK | SealFlag::F_SEAL_GROW)).unwrap();

    fd
}

/// Seals `fd` against future writes and reopens it `O_RDONLY | O_CLOEXEC` so
/// recipients cannot map it writable or mutate it via `write`/`pwrite`.
pub(crate) fn into_readonly_fd(fd: OwnedFd) -> OwnedFd {
    fcntl(&fd, FcntlArg::F_ADD_SEALS(SealFlag::F_SEAL_FUTURE_WRITE | SealFlag::F_SEAL_SEAL))
        .unwrap();
    let path = format!("/proc/self/fd/{}", fd.as_raw_fd());
    let ro_fd = open(path.as_str(), OFlag::O_RDONLY | OFlag::O_CLOEXEC, Mode::empty()).unwrap();
    drop(fd);

    ro_fd
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::FileExt;

    use nix::errno::Errno;
    use nix::fcntl::{OFlag, open};
    use nix::sys::stat::Mode;
    use nix::unistd::ftruncate;
    use oc_alloc::Page;

    use crate::{ShmemRo, ShmemRw};

    #[test]
    fn sealed() {
        let (_shmem, fd) = ShmemRw::create(4096, Page::Base);

        assert!(ftruncate(&fd, 0).is_err());
        assert!(ftruncate(&fd, 8192).is_err());
    }

    #[test]
    fn create_ro_fd_blocks_writes_and_rw_joins() {
        let (writer, ro_fd) = ShmemRw::create_ro_fd(4096, Page::Base);
        let reader = ShmemRo::join(&ro_fd).unwrap();

        // Creator's existing RW mapping remains writable and visible to RO
        // readers.
        unsafe { writer.as_ptr().add(64).write(0xAB) };
        assert_eq!(unsafe { reader.as_ptr().add(64).read() }, 0xAB);

        // Recipient cannot map the fd read-write.
        let rw_err = ShmemRw::join(&ro_fd).err().unwrap();
        assert_eq!(rw_err.raw_os_error(), Some(Errno::EACCES as i32));

        // Recipient cannot mutate the region via pwrite/write.
        let ro_file = File::from(ro_fd.try_clone().unwrap());
        let write_err = ro_file.write_all_at(&[1, 2, 3], 0).unwrap_err();
        assert_eq!(write_err.raw_os_error(), Some(Errno::EBADF as i32));

        // Even reopening via /proc/self/fd as O_RDWR cannot bypass
        // F_SEAL_FUTURE_WRITE.
        let proc_path = format!("/proc/self/fd/{}", ro_fd.as_raw_fd());
        let reopened =
            open(proc_path.as_str(), OFlag::O_RDWR | OFlag::O_CLOEXEC, Mode::empty()).unwrap();
        let reopened_rw_err = ShmemRw::join(&reopened).err().unwrap();
        assert_eq!(reopened_rw_err.raw_os_error(), Some(Errno::EPERM as i32));
        let reopened_file = File::from(reopened);
        let reopened_write_err = reopened_file.write_all_at(&[4, 5, 6], 0).unwrap_err();
        assert_eq!(reopened_write_err.raw_os_error(), Some(Errno::EPERM as i32));
    }
}
