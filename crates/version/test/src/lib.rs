//! Consumer of `oc-version`: checks the macros against a real
//! `oc_version::emit` build script.

#![cfg(test)]

#[test]
fn version_matches_dynamic() {
    assert_eq!(oc_version::version!(), oc_version::version_dynamic!());
}

#[test]
fn long_version_matches_dynamic() {
    assert_eq!(oc_version::long_version!(), oc_version::long_version_dynamic!());
}
