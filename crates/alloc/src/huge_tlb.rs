use std::alloc::{AllocError, Allocator, Layout};
use std::io::Write;
use std::ptr::{self, NonNull};

/// Allocator that maps memory from the `HugeTLB` pool of the given page size.
///
/// Each allocation is rounded up to whole huge pages, so use it only for a few
/// large allocations.
#[derive(Debug, Clone, Copy)]
pub enum HugeTlb {
    /// 2 MiB pages.
    Mib2,
    /// 1 GiB pages.
    Gib1,
}

impl HugeTlb {
    const fn page(self) -> usize {
        match self {
            Self::Mib2 => 2 * 1024 * 1024,
            Self::Gib1 => 1024 * 1024 * 1024,
        }
    }

    const fn mmap_flag(self) -> libc::c_int {
        match self {
            Self::Mib2 => libc::MAP_HUGE_2MB,
            Self::Gib1 => libc::MAP_HUGE_1GB,
        }
    }

    /// Bytes mapped for an allocation of `size` bytes.
    const fn mapped_len(self, size: usize) -> usize {
        size.next_multiple_of(self.page())
    }
}

unsafe impl Allocator for HugeTlb {
    /// # Errors
    ///
    /// - If `layout` has size 0.
    /// - If `layout` has an alignment above the page size.
    /// - If the pool has too few free pages; see
    ///   `/sys/kernel/mm/hugepages/hugepages-<size>kB/nr_hugepages`.
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if layout.size() == 0 || layout.align() > self.page() {
            return Err(AllocError);
        }

        let len = self.mapped_len(layout.size());
        if len > isize::MAX as usize {
            return Err(AllocError);
        }
        let buffer = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_HUGETLB | self.mmap_flag(),
                -1,
                0,
            )
        };
        if buffer == libc::MAP_FAILED {
            return Err(AllocError);
        }
        let buffer = NonNull::new(buffer.cast()).ok_or(AllocError)?;

        Ok(NonNull::slice_from_raw_parts(buffer, len))
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        let ret = unsafe { libc::munmap(ptr.as_ptr().cast(), self.mapped_len(layout.size())) };
        if ret != 0 {
            // Abort without unwinding.
            let _ = writeln!(
                std::io::stderr(),
                "munmap failed; err={}",
                std::io::Error::last_os_error()
            );
            std::process::abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mapped_len_rounds_up() {
        assert_eq!(HugeTlb::Mib2.mapped_len(1), 2 * 1024 * 1024);
        assert_eq!(HugeTlb::Mib2.mapped_len(2 * 1024 * 1024), 2 * 1024 * 1024);
        assert_eq!(HugeTlb::Mib2.mapped_len(2 * 1024 * 1024 + 1), 4 * 1024 * 1024);
    }

    #[test]
    fn zero_size() {
        assert!(
            HugeTlb::Mib2
                .allocate(Layout::from_size_align(0, 1).unwrap())
                .is_err()
        );
    }

    #[test]
    fn size_above_isize_max() {
        let layout = Layout::from_size_align(isize::MAX as usize, 1).unwrap();

        assert!(HugeTlb::Mib2.allocate(layout).is_err());
    }

    #[test]
    fn alignment_above_page() {
        let layout = Layout::from_size_align(8, 4 * 1024 * 1024).unwrap();

        assert!(HugeTlb::Mib2.allocate(layout).is_err());
    }
}
