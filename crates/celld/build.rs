// Copyright 2026 Deno Land Inc. Apache-2.0 license.

use std::io::Write as _;
use std::path::PathBuf;

#[allow(clippy::disallowed_methods)]
fn main() {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let sim_dir = manifest_dir.join("sim");

    let mappings = [
        ("CELLD_INTERNAL_ASYNCRT", "asyncrt.rs"),
        ("CELLD_INTERNAL_ASYNCRT_TESTS", "tests/asyncrt_tests.rs"),
        ("CELLD_INTERNAL_SQLITE_FAULT", "sqlite_fault.rs"),
        ("CELLD_CONFORMANCE_SIM_STORE_TESTS", "sim_store.rs"),
        ("CELLD_CONFORMANCE_SIM_CELL_HOST_TESTS", "sim_cell_host.rs"),
        ("CELLD_INTERNAL_ACTOR_OBSERVERS", "observers/actor_observers.rs"),
        ("CELLD_INTERNAL_STORAGE_OBSERVERS", "observers/storage_observers.rs"),
        ("CELLD_INTERNAL_NODE_LOG_OBSERVERS", "observers/node_log_observers.rs"),
        ("CELLD_INTERNAL_LTX_REPL_OBSERVERS", "observers/ltx_repl_observers.rs"),
        ("CELLD_INTERNAL_JS_OBSERVERS", "observers/js_observers.rs"),
        ("CELLD_INTERNAL_SIMULATION_REPRODUCTION", "tests/simulation_reproduction.rs"),
        ("CELLD_INTERNAL_COMPOSED_SIMULATION", "tests/composed_simulation.rs"),
        ("CELLD_INTERNAL_TOKEN_PROBE", "tests/token_probe.rs"),
        ("CELLD_CONFORMANCE_WORLD_TESTS", "tests/world_tests.rs"),
        ("CELLD_CONFORMANCE_WORLD_S1_TESTS", "tests/world_s1_tests.rs"),
        ("CELLD_CONFORMANCE_WORLD_S2_TESTS", "tests/world_s2_tests.rs"),
        ("CELLD_CONFORMANCE_WORLD_S3_TESTS", "tests/world_s3_tests.rs"),
        ("CELLD_CONFORMANCE_WORLD_S5A_TESTS", "tests/world_s5a_tests.rs"),
        ("CELLD_CONFORMANCE_WORLD_S5B_TESTS", "tests/world_s5b_tests.rs"),
        ("CELLD_CONFORMANCE_WORLD_S5C_TESTS", "tests/world_s5c_tests.rs"),
        ("CELLD_CONFORMANCE_O3_ORACLE_TESTS", "tests/o3_oracle.rs"),
        ("CELLD_CONFORMANCE_WORLD_COVERAGE_TESTS", "tests/world_coverage.rs"),
        ("CELLD_CONFORMANCE_CORE_LOOP_TESTS", "tests/core_loop_tests.rs"),
        ("CELLD_CONFORMANCE_FACET_FAILURE_TESTS", "tests/facet_failure_tests.rs"),
        ("CELLD_INTERNAL_PYTHON_DEPLOY_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_ASSETS_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_BUCKET_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_MEMORY_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_CLI_OUTPUT_TESTS", "tests/stubs.rs"),
        ("CELLD_CONFORMANCE_SOCKET_CANCEL_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_INPUT_GATE_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_DEPLOY_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_KV_CLI_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_LOCAL_STORE_TESTS", "tests/stubs.rs"),
        ("CELLD_CONFORMANCE_PEER_TUNNEL_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_MACHINE_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_FLEET_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_TELEMETRY_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_DEV_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_WEBSOCKET_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_STORAGE_TESTS", "tests/stubs.rs"),
        ("CELLD_INTERNAL_OWNERSHIP_STORE_TESTS", "tests/stubs.rs"),
        ("CELLD_CONFORMANCE_MAIN_DURABILITY_TESTS", "tests/stubs.rs"),
    ];

    let mut out = std::io::stdout();
    for (env_var, rel_path) in mappings {
        let _ = writeln!(out, "cargo:rerun-if-env-changed={env_var}");
        if std::env::var_os(env_var).is_none() {
            let target_path = sim_dir.join(rel_path);
            let path_to_use = if target_path.exists() {
                target_path
            } else if rel_path.starts_with("tests/") {
                sim_dir.join("tests/stubs.rs")
            } else {
                target_path
            };
            let _ = writeln!(out, "cargo:rustc-env={env_var}={}", path_to_use.display());
        }
    }

    let _ = writeln!(out, "cargo:rerun-if-changed=sim");
}
