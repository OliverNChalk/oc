//! A second `init` panics and leaves the first logger as it was.

use std::sync::{Arc, Mutex};

struct Sink(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Sink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);

        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn init_twice() {
    let out = Arc::new(Mutex::new(Vec::new()));
    oc_log::init_with(1 << 12, oc_alloc::Page::Base, Sink(out.clone()));
    assert!(
        std::panic::catch_unwind(|| {
            oc_log::init_with(1 << 16, oc_alloc::Page::Base, std::io::sink());
        })
        .is_err()
    );

    // Too large for the first capacity, so a new thread drops it.
    std::thread::spawn(|| oc_log::info!(big = &"x".repeat(1 << 13), "Big"))
        .join()
        .unwrap();
    oc_log::assert_flush();

    let out = String::from_utf8(out.lock().unwrap().clone()).unwrap();
    assert!(out.contains(r#""msg":"log dropped""#), "{out}");
}
