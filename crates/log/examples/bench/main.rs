//! Producer-side latency of `log!` as a distribution, with the consumer in
//! several states, plus the clocks and a `println!`-shaped baseline.
//!
//! `cargo run --profile performance -p oc-log --example bench [filter]`
//!
//! Needs rdtsc and core pinning, so it only builds on `x86_64` Linux, and not
//! under Miri.

#[cfg(all(target_os = "linux", target_arch = "x86_64", not(miri)))]
mod bench;

#[cfg(all(target_os = "linux", target_arch = "x86_64", not(miri)))]
fn main() {
    bench::main();
}

#[cfg(not(all(target_os = "linux", target_arch = "x86_64", not(miri))))]
fn main() {
    panic!("bench needs x86_64 Linux and no Miri");
}
