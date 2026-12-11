//! A `Display` impl that logs runs on the Log thread, where it must panic.

use std::fmt::{Display, Formatter};
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy)]
struct Chatty;

impl Display for Chatty {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        // An explicit ring must not get past the check.
        oc_log::init_thread();
        oc_log::info!("From the formatter");

        write!(f, "chatty")
    }
}

#[test]
fn formatter_that_logs_panics() {
    let panics = Arc::new(Mutex::new(Vec::new()));
    std::panic::set_hook(Box::new({
        let panics = panics.clone();
        move |info| panics.lock().unwrap().push(info.to_string())
    }));

    oc_log::init_with(1 << 12, oc_alloc::Page::Base, std::io::sink());
    oc_log::info!(value = %Chatty, "From main");
    // The Log thread is dead, so the join in `assert_flush` panics.
    assert!(std::panic::catch_unwind(oc_log::assert_flush).is_err());
    drop(std::panic::take_hook());

    let panics = panics.lock().unwrap().clone();
    assert!(panics[0].contains("on the Log thread"), "{panics:?}");
}
