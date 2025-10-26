// Activate some of the Rust 2024 lints to make the future migration easier.
#![warn(if_let_rescope)]
#![warn(keyword_idents_2024)]
#![warn(missing_unsafe_on_extern)]
#![warn(rust_2024_guarded_string_incompatible_syntax)]
#![warn(rust_2024_incompatible_pat)]
#![warn(tail_expr_drop_order)]
#![warn(unsafe_attr_outside_unsafe)]
#![warn(unsafe_op_in_unsafe_fn)]
#![no_std]

#[cfg(not(feature = "agave-unstable-api"))]
compile_error!(
    "This crate is part of the Agave Unstable API as of v4.0.0.
     Enable the `agave-unstable-api` feature in your dependency to use it."
);

#[cfg(all(target_os = "linux", not(target_arch = "bpf")))]
#[unsafe(no_mangle)]
pub static AGAVE_XDP_EBPF_PROGRAM: [u8; aya::include_bytes_aligned!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/agave-xdp-prog"
))
.len()] = unsafe {
    core::ptr::read(
        aya::include_bytes_aligned!(concat!(env!("CARGO_MANIFEST_DIR"), "/agave-xdp-prog"))
            .as_ptr()
            .cast(),
    )
};
