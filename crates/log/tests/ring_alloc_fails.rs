//! A thread whose ring cannot be allocated panics alone.

#[cfg(target_os = "linux")]
#[cfg_attr(miri, ignore)]
#[test]
fn ring_alloc_fails() {
    // Each ring needs 2 GiB of address space.
    oc_log::init_with(1 << 30, oc_alloc::Page::Base, std::io::sink());
    // Leaves 1 GiB: room for a thread, not for its ring.
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let used = status
        .lines()
        .find_map(|line| line.strip_prefix("VmSize:"))
        .unwrap();
    let used: u64 = used.trim().strip_suffix(" kB").unwrap().parse().unwrap();
    let limit = used * 1024 + (1 << 30);
    let limit = libc::rlimit { rlim_cur: limit, rlim_max: limit };
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_AS, &raw const limit) }, 0);

    let err = std::thread::spawn(oc_log::init_thread).join().unwrap_err();
    assert!(
        err.downcast_ref::<String>()
            .unwrap()
            .starts_with("allocate failed")
    );
    oc_log::assert_flush();
}
