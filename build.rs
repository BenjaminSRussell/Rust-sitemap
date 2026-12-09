fn main() {
    // Homebrew's lib dir only exists (and only matters for libiconv/python) on macOS.
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo:rustc-link-arg=-Wl,-rpath,/opt/homebrew/lib");

        // pyo3 may link against a Python3.framework (e.g. the Xcode / Command Line
        // Tools python 3.9), which is referenced as @rpath/Python3.framework/...
        // Add the interpreter's framework prefix to the rpath so test binaries load.
        let python = std::env::var("PYO3_PYTHON").unwrap_or_else(|_| "python3".into());
        if let Ok(out) = std::process::Command::new(python)
            .args([
                "-c",
                "import sysconfig;print(sysconfig.get_config_var('PYTHONFRAMEWORKPREFIX') or '')",
            ])
            .output()
        {
            let prefix = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if out.status.success() && !prefix.is_empty() {
                println!("cargo:rustc-link-arg=-Wl,-rpath,{prefix}");
            }
        }
        println!("cargo:rerun-if-env-changed=PYO3_PYTHON");
    }
}
