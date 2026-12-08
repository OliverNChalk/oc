use std::path::Path;

/// Reads the whole file, or panics with the path.
#[must_use]
pub fn must_read(path: &Path) -> Vec<u8> {
    std::fs::read(path)
        .unwrap_or_else(|err| panic!("Failed to read file; err={err}; path={}", path.display()))
}
