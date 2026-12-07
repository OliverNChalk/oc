#[cfg(target_os = "linux")]
mod huge_tlb;

#[cfg(target_os = "linux")]
pub use huge_tlb::HugeTlb;

const PAGE: usize = 4096;

/// Writes one byte to each 4 KiB page of `buffer`, so later accesses take no
/// page faults.
///
/// # Safety
///
/// `buffer` must be valid for writes of `len` bytes.
pub unsafe fn prefault(buffer: *mut u8, len: usize) {
    let mut offset = 0;
    while offset < len {
        unsafe { buffer.add(offset).write_volatile(0) };
        offset += PAGE - (buffer.addr() + offset) % PAGE;
    }
}
