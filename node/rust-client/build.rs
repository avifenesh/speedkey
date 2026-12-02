// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

extern crate napi_build;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    napi_build::setup();
}
