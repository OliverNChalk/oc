use std::alloc::{AllocError, Allocator, Layout};
use std::io::Write;
use std::ptr::{self, NonNull};

/// Page size of a mapping.
///
/// As an allocator, it maps anonymous memory in pages of this size. Each
/// allocation is rounded up to whole pages, so use it only for a few large
/// allocations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    expect(clippy::unsafe_derive_deserialize, reason = "unit enum has no validity invariants")
)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
pub enum Page {
    /// The base page of the system: 4 KiB on `x86_64`, 16 KiB on Apple
    /// Silicon.
    Base,
    /// 2 MiB pages from the `HugeTLB` pool.
    #[cfg(target_os = "linux")]
    Mib2,
    /// 1 GiB pages from the `HugeTLB` pool.
    #[cfg(target_os = "linux")]
    Gib1,
}

impl Page {
    /// Returns the page size in bytes.
    #[must_use]
    pub fn size(self) -> usize {
        match self {
            Self::Base => {
                let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
                assert!(size > 0, "sysconf failed; err={}", std::io::Error::last_os_error());

                size as usize
            }
            #[cfg(target_os = "linux")]
            Self::Mib2 => 2 * 1024 * 1024,
            #[cfg(target_os = "linux")]
            Self::Gib1 => 1024 * 1024 * 1024,
        }
    }

    const fn mmap_flags(self) -> libc::c_int {
        match self {
            Self::Base => 0,
            #[cfg(target_os = "linux")]
            Self::Mib2 => libc::MAP_HUGETLB | libc::MAP_HUGE_2MB,
            #[cfg(target_os = "linux")]
            Self::Gib1 => libc::MAP_HUGETLB | libc::MAP_HUGE_1GB,
        }
    }

    /// Bytes mapped for an allocation of `size` bytes.
    fn mapped_len(self, size: usize) -> usize {
        size.next_multiple_of(self.size())
    }
}

unsafe impl Allocator for Page {
    /// # Errors
    ///
    /// - If `layout` has size 0.
    /// - If `layout` has an alignment above the page size.
    /// - If the `HugeTLB` pool has too few free pages; see
    ///   `/sys/kernel/mm/hugepages/hugepages-<size>kB/nr_hugepages`.
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if layout.size() == 0 || layout.align() > self.size() {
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
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | self.mmap_flags(),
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
    fn base_round_trip() {
        let page = Page::Base;
        let layout = Layout::from_size_align(page.size() + 1, 8).unwrap();

        let buffer = page.allocate(layout).unwrap();
        assert_eq!(buffer.len(), 2 * page.size());
        // A new mapping is zeroed.
        let bytes =
            unsafe { std::slice::from_raw_parts_mut(buffer.as_ptr().cast::<u8>(), buffer.len()) };
        assert!(bytes.iter().all(|byte| *byte == 0));
        bytes[page.size()] = 42;

        unsafe { page.deallocate(buffer.cast(), layout) };
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn mapped_len_rounds_up() {
        assert_eq!(Page::Mib2.mapped_len(1), 2 * 1024 * 1024);
        assert_eq!(Page::Mib2.mapped_len(2 * 1024 * 1024), 2 * 1024 * 1024);
        assert_eq!(Page::Mib2.mapped_len(2 * 1024 * 1024 + 1), 4 * 1024 * 1024);
    }

    #[test]
    fn zero_size() {
        assert!(
            Page::Base
                .allocate(Layout::from_size_align(0, 1).unwrap())
                .is_err()
        );
    }

    #[test]
    fn size_above_isize_max() {
        let layout = Layout::from_size_align(isize::MAX as usize, 1).unwrap();

        assert!(Page::Base.allocate(layout).is_err());
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn alignment_above_page() {
        let layout = Layout::from_size_align(8, 4 * 1024 * 1024).unwrap();

        assert!(Page::Mib2.allocate(layout).is_err());
    }

    #[cfg(feature = "serde")]
    #[test]
    fn serde_roundtrip() {
        let cases = [
            (Page::Base, r#""base""#),
            #[cfg(target_os = "linux")]
            (Page::Mib2, r#""mib2""#),
            #[cfg(target_os = "linux")]
            (Page::Gib1, r#""gib1""#),
        ];

        for (page, expected) in cases {
            assert_eq!(serde_json::to_string(&page).unwrap(), expected);
            assert_eq!(serde_json::from_str::<Page>(expected).unwrap(), page);
        }
        assert!(serde_json::from_str::<Page>(r#""unknown""#).is_err());
    }
}
