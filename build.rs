fn main() {
    // Homebrew's lib dir only exists (and only matters for libiconv/python) on macOS.
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo:rustc-link-arg=-Wl,-rpath,/opt/homebrew/lib");
        // Without Homebrew, Python3.framework ships with the Xcode Command Line
        // Tools / Xcode; pyo3 links @rpath/Python3.framework.
        println!(
            "cargo:rustc-link-arg=-Wl,-rpath,/Library/Developer/CommandLineTools/Library/Frameworks"
        );
        println!(
            "cargo:rustc-link-arg=-Wl,-rpath,/Applications/Xcode.app/Contents/Developer/Library/Frameworks"
        );
    }
}
