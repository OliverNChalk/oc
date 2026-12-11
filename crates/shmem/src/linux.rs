//! A sealed memfd.

use std::os::fd::OwnedFd;

use nix::fcntl::{FcntlArg, SealFlag, fcntl};
use nix::sys::memfd::{MFdFlags, memfd_create};
use nix::sys::mman::MapFlags;
use nix::unistd::ftruncate;
use oc_alloc::Page;

/// Shared; asks the kernel to fault in all pages at the map.
pub(crate) const MAP_FLAGS: MapFlags = MapFlags::MAP_SHARED.union(MapFlags::MAP_POPULATE);

/// Makes the fd of a zeroed region of `len` bytes, which must be whole pages.
/// The region cannot be resized.
pub(crate) fn create(len: usize, page: Page) -> OwnedFd {
    let flags = match page {
        Page::Base => MFdFlags::empty(),
        Page::Mib2 => MFdFlags::MFD_HUGETLB | MFdFlags::MFD_HUGE_2MB,
        Page::Gib1 => MFdFlags::MFD_HUGETLB | MFdFlags::MFD_HUGE_1GB,
    };
    let fd = memfd_create("oc-shmem", MFdFlags::MFD_CLOEXEC | MFdFlags::MFD_ALLOW_SEALING | flags)
        .unwrap();
    ftruncate(&fd, len as i64).unwrap();
    fcntl(
        &fd,
        FcntlArg::F_ADD_SEALS(
            SealFlag::F_SEAL_SHRINK | SealFlag::F_SEAL_GROW | SealFlag::F_SEAL_SEAL,
        ),
    )
    .unwrap();

    fd
}

#[cfg(test)]
mod tests {
    use nix::unistd::ftruncate;
    use oc_alloc::Page;

    use crate::Shmem;

    #[test]
    fn sealed() {
        let (_shmem, fd) = Shmem::create(4096, Page::Base);

        assert!(ftruncate(&fd, 0).is_err());
        assert!(ftruncate(&fd, 8192).is_err());
    }
}
