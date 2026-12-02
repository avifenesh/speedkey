// Copyright Valkey GLIDE Project Contributors - SPDX Identifier: Apache-2.0

#[cfg(feature = "proto")]
fn build_protobuf() {
    const SCHEMAS: [&str; 3] = [
        "src/protobuf/command_request.proto",
        "src/protobuf/response.proto",
        "src/protobuf/connection_request.proto",
    ];
    for schema in SCHEMAS {
        println!("cargo:rerun-if-changed={schema}");
    }
    let customization_options = protobuf_codegen::Customize::default()
        .lite_runtime(false)
        .tokio_bytes(true)
        .tokio_bytes_for_string(true);
    protobuf_codegen::Codegen::new()
        .cargo_out_dir("protobuf")
        .include("src")
        .inputs(SCHEMAS)
        .customize(customization_options)
        .out_dir("src/generated")
        .run_from_script();
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=VALKEY_GLIDE_DNS_TESTS_ENABLED");
    #[cfg(feature = "proto")]
    build_protobuf();

    // Create 'dns_tests_enabled' configuration flag.
    // See README.md#dns-tests for setup instructions.
    println!("cargo::rustc-check-cfg=cfg(dns_tests_enabled)");
    if std::env::var("VALKEY_GLIDE_DNS_TESTS_ENABLED").is_ok() {
        println!("cargo:rustc-cfg=dns_tests_enabled");
    }
}
