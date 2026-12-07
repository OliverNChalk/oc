#[cfg(not(target_pointer_width = "64"))]
compile_error!("oc-ring requires a 64-bit target");

mod byte_ring;

pub use byte_ring::{ByteRing, Full};
