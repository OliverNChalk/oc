//! Version strings for `clap` and logs, from the git, `rustc` and `cargo`
//! state that the build script records.
//!
//! Call [`emit`] from `build.rs`, with the `build` feature on the
//! `[build-dependencies]` entry:
//!
//! ```ignore
//! fn main() {
//!     oc_version::emit();
//! }
//! ```
//!
//! Then read the strings with [`version!`] and [`long_version!`], or with
//! [`version_dynamic!`] and [`long_version_dynamic!`]:
//!
//! ```ignore
//! #[derive(clap::Parser)]
//! #[command(version = oc_version::version!(), long_version = oc_version::long_version!())]
//! struct Args {}
//! ```
//!
//! A crate that does not call [`emit`] fails to compile at the macro.
//!
//! A build without a git repository gets the `VERGEN_UNAVAILABLE` placeholder
//! for each git value. Set `VERGEN_GIT_SHA`, `VERGEN_GIT_DIRTY`,
//! `VERGEN_GIT_COMMIT_TIMESTAMP` or `VERGEN_GIT_COMMIT_MESSAGE` in the build
//! environment to supply a value.

/// Version info for the current program.
///
/// # Example
/// `2.0.0 (b142e42 2024-09-09T12:52:12.000000000Z)`
#[macro_export]
macro_rules! version {
    () => {
        env!("OC_VERSION")
    };
}

/// Detailed version info for the current program.
///
/// # Example
/// ```text
/// my-crate
/// Version:       2.0.0 (b142e42 2024-09-09T12:52:12.000000000Z)
/// Rustc Version: 1.86.0
/// Rustc Host:    x86_64-unknown-linux-gnu
/// Cargo Target:  x86_64-unknown-linux-gnu
///
/// feat: support message-pack encoding
/// ```
#[macro_export]
macro_rules! long_version {
    () => {
        concat!(
            "\nVersion:       ",
            $crate::version!(),
            "\nRustc Version: ",
            env!("VERGEN_RUSTC_SEMVER"),
            "\nRustc Host:    ",
            env!("VERGEN_RUSTC_HOST_TRIPLE"),
            "\nCargo Target:  ",
            env!("VERGEN_CARGO_TARGET_TRIPLE"),
            "\n\n",
            env!("OC_VERSION_COMMIT_SUBJECT"),
        )
    };
}

/// [`version!`], but the environment at run time can replace each git part:
/// `GIT_SHA`, `GIT_DIRTY` and `GIT_COMMIT_TIMESTAMP`.
#[macro_export]
macro_rules! version_dynamic {
    () => {
        $crate::__version_dynamic(
            env!("CARGO_PKG_VERSION"),
            env!("VERGEN_GIT_SHA"),
            env!("VERGEN_GIT_DIRTY"),
            env!("VERGEN_GIT_COMMIT_TIMESTAMP"),
        )
    };
}

/// [`long_version!`], but the environment at run time can replace each part:
/// the [`version_dynamic!`] variables, `RUSTC_SEMVER`, `RUSTC_HOST_TRIPLE`,
/// `CARGO_TARGET_TRIPLE` and `GIT_COMMIT_MESSAGE`.
#[macro_export]
macro_rules! long_version_dynamic {
    () => {
        $crate::__long_version_dynamic(
            &$crate::version_dynamic!(),
            env!("VERGEN_RUSTC_SEMVER"),
            env!("VERGEN_RUSTC_HOST_TRIPLE"),
            env!("VERGEN_CARGO_TARGET_TRIPLE"),
            env!("OC_VERSION_COMMIT_SUBJECT"),
        )
    };
}

/// Emits the build variables that the macros read. Call it from `build.rs`.
#[cfg(feature = "build")]
#[expect(clippy::print_stdout, reason = "cargo reads build instructions from stdout")]
pub fn emit() {
    use vergen_git2::{Cargo, Emitter, Git2, Rustc};
    use vergen_lib::VergenKey;

    let git2 = Git2::builder()
        .sha(true)
        .dirty(true)
        .commit_message(true)
        .commit_timestamp(true)
        .build();
    let rustc = Rustc::builder().host_triple(true).semver(true).build();
    let cargo = Cargo::builder().target_triple(true).build();

    let mut emitter = Emitter::default();
    emitter
        .default_on_error()
        .add_instructions(&git2)
        .unwrap()
        .add_instructions(&rustc)
        .unwrap()
        .add_instructions(&cargo)
        .unwrap()
        .emit()
        .unwrap();

    let vars = emitter.cargo_rustc_env_map();
    println!(
        "cargo:rustc-env=OC_VERSION={}",
        format(
            &std::env::var("CARGO_PKG_VERSION").unwrap(),
            &vars[&VergenKey::GitSha],
            &vars[&VergenKey::GitDirty],
            &vars[&VergenKey::GitCommitTimestamp],
        ),
    );
    println!(
        "cargo:rustc-env=OC_VERSION_COMMIT_SUBJECT={}",
        vars[&VergenKey::GitCommitMessage]
            .lines()
            .next()
            .unwrap_or_default(),
    );

    // Rerun when a build-time override changes.
    for name in [
        "VERGEN_GIT_SHA",
        "VERGEN_GIT_DIRTY",
        "VERGEN_GIT_COMMIT_TIMESTAMP",
        "VERGEN_GIT_COMMIT_MESSAGE",
    ] {
        println!("cargo:rerun-if-env-changed={name}");
    }
}

#[doc(hidden)]
#[must_use]
pub fn __version_dynamic(version: &str, sha: &str, dirty: &str, timestamp: &str) -> String {
    format(
        version,
        &var("GIT_SHA", sha),
        &var("GIT_DIRTY", dirty),
        &var("GIT_COMMIT_TIMESTAMP", timestamp),
    )
}

#[doc(hidden)]
#[must_use]
pub fn __long_version_dynamic(
    version: &str,
    rustc: &str,
    host: &str,
    target: &str,
    subject: &str,
) -> String {
    format!(
        "\nVersion:       {version}\nRustc Version: {}\nRustc Host:    {}\nCargo Target:  {}\n\n{}",
        var("RUSTC_SEMVER", rustc),
        var("RUSTC_HOST_TRIPLE", host),
        var("CARGO_TARGET_TRIPLE", target),
        var("GIT_COMMIT_MESSAGE", subject),
    )
}

fn var(name: &str, default: &str) -> String {
    match std::env::var(name) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => default.to_string(),
        Err(err) => panic!("Failed to read environment variable; name={name}; err={err}"),
    }
}

fn format(version: &str, sha: &str, dirty: &str, timestamp: &str) -> String {
    let dirty = match dirty {
        "true" => "-dirty",
        // Vergen sets the placeholder when the build has no git repository.
        "false" | "VERGEN_UNAVAILABLE" => "",
        _ => panic!("Unexpected git dirty state; dirty={dirty}"),
    };

    format!("{version} ({sha}{dirty} {timestamp})")
}

#[cfg(test)]
mod tests {
    use expect_test::expect;

    use super::{__version_dynamic, format};

    #[test]
    fn format_clean() {
        expect!["2.0.0 (b142e42 2024-09-09T12:52:12.000000000Z)"].assert_eq(&format(
            "2.0.0",
            "b142e42",
            "false",
            "2024-09-09T12:52:12.000000000Z",
        ));
    }

    #[test]
    fn format_dirty() {
        expect!["2.0.0 (b142e42-dirty 2024-09-09T12:52:12.000000000Z)"].assert_eq(&format(
            "2.0.0",
            "b142e42",
            "true",
            "2024-09-09T12:52:12.000000000Z",
        ));
    }

    #[test]
    fn format_no_git() {
        expect!["2.0.0 (VERGEN_UNAVAILABLE VERGEN_UNAVAILABLE)"].assert_eq(&format(
            "2.0.0",
            "VERGEN_UNAVAILABLE",
            "VERGEN_UNAVAILABLE",
            "VERGEN_UNAVAILABLE",
        ));
    }

    #[test]
    fn version_dynamic_keeps_build_version() {
        // `cargo test` sets `CARGO_PKG_VERSION` to the version of this crate.
        expect!["2.0.0 (b142e42 2024-09-09T12:52:12.000000000Z)"].assert_eq(&__version_dynamic(
            "2.0.0",
            "b142e42",
            "false",
            "2024-09-09T12:52:12.000000000Z",
        ));
    }

    #[test]
    #[should_panic(expected = "Unexpected git dirty state; dirty=yes")]
    fn format_unknown_dirty() {
        format("2.0.0", "b142e42", "yes", "2024-09-09T12:52:12.000000000Z");
    }
}
