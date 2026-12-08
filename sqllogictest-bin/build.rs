fn main() {
    println!("cargo:rerun-if-env-changed=DUCKDB_LIB_DIR");
    if std::env::var_os("CARGO_FEATURE_DUCKDB").is_some() {
        if let Some(directory) = std::env::var_os("DUCKDB_LIB_DIR") {
            println!(
                "cargo:rustc-link-arg-bins=-Wl,-rpath,{}",
                directory.to_string_lossy()
            );
        }
    }
}
