fn main() {
    // Enable the `invariant` attribute of zerocopy.
    println!("cargo::rustc-cfg=zerocopy_unstable_ptr");
}
