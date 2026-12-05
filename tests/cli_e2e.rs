//! End-to-end: the real `rust_sitemap` binary against a local HTTP site.
//! crawl -> export-sitemap -> (index split) -> wipe, plus robots.txt and exit-code behaviour.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Output};

/// "/" links to /a, /b and /private; every page links back to "/". /private is disallowed by robots.txt.
fn spawn_site() -> u16 {
    spawn_site_with(true)
}

fn spawn_site_with(serve_robots: bool) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut request_line = String::new();
                if reader.read_line(&mut request_line).is_err() {
                    return;
                }
                let path = request_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/")
                    .to_string();
                let mut line = String::new();
                while reader.read_line(&mut line).map(|n| n > 2).unwrap_or(false) {
                    line.clear();
                }
                let (status, ctype, body) = match path.as_str() {
                    "/" => (
                        "200 OK",
                        "text/html",
                        r#"<html><head><title>home</title></head><body><a href="/a">a</a><a href="/b">b</a><a href="/private">p</a></body></html>"#,
                    ),
                    "/a" | "/b" | "/private" => (
                        "200 OK",
                        "text/html",
                        r#"<html><head><title>leaf</title></head><body><a href="/">home</a></body></html>"#,
                    ),
                    "/robots.txt" if serve_robots => (
                        "200 OK",
                        "text/plain",
                        "User-agent: *\nDisallow: /private\n",
                    ),
                    _ => ("404 Not Found", "text/plain", "nope"),
                };
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            });
        }
    });
    port
}

fn bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_rust_sitemap"))
}

fn crawl(port: u16, data: &Path, extra: &[&str]) -> Output {
    let mut cmd = bin();
    cmd.args([
        "crawl",
        "--start-url",
        &format!("http://127.0.0.1:{port}/"),
        "--data-dir",
        data.to_str().unwrap(),
        "--workers",
        "4",
        "--idle-plateau-secs",
        "1",
        "--idle-grace-secs",
        "1",
    ])
    .args(extra);
    cmd.output().expect("run crawler")
}

fn export(data: &Path, out: &Path, extra: &[&str]) -> Output {
    bin()
        .args([
            "export-sitemap",
            "--data-dir",
            data.to_str().unwrap(),
            "--output",
            out.to_str().unwrap(),
        ])
        .args(extra)
        .output()
        .expect("run export")
}

#[test]
fn crawl_then_export_produces_a_valid_sitemap() {
    let port = spawn_site();
    let data = tempfile::tempdir().unwrap();
    let out = crawl(port, data.path(), &["--ignore-robots"]);
    assert!(
        out.status.success(),
        "crawl failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // the crawl itself must already have written sitemap.xml (it used to fail: "Database already open")
    let auto =
        std::fs::read_to_string(data.path().join("sitemap.xml")).expect("crawl writes sitemap.xml");
    assert_eq!(auto.matches("<url>").count(), 4, "{auto}");
    assert!(!String::from_utf8_lossy(&out.stderr).contains("Failed to export XML"));

    let xml_path = data.path().join("out.xml");
    let out = export(data.path(), &xml_path, &["--include-changefreq"]);
    assert!(
        out.status.success(),
        "export failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let xml = std::fs::read_to_string(&xml_path).unwrap();
    assert!(xml.starts_with("<?xml"), "{xml}");
    assert!(xml.contains("<urlset"));
    for p in ["/", "/a", "/b", "/private"] {
        assert!(
            xml.contains(&format!("<loc>http://127.0.0.1:{port}{p}</loc>")),
            "missing {p} in {xml}"
        );
    }
    assert!(xml.contains("<changefreq>weekly</changefreq>"));
    assert!(
        xml.contains("<priority>1.0</priority>"),
        "start page has depth-0 priority"
    );
    assert_eq!(xml.matches("<url>").count(), 4);
}

#[test]
fn robots_txt_is_honoured_unless_ignored() {
    let port = spawn_site();
    let data = tempfile::tempdir().unwrap();
    let out = crawl(port, data.path(), &[]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let xml_path = data.path().join("robots.xml");
    assert!(export(data.path(), &xml_path, &[]).status.success());
    let xml = std::fs::read_to_string(&xml_path).unwrap();
    assert!(
        xml.contains("/a</loc>") && xml.contains("/b</loc>"),
        "{xml}"
    );
    assert!(
        !xml.contains("/private"),
        "robots-disallowed path must not be crawled: {xml}"
    );
}

#[test]
fn missing_robots_txt_means_crawl_everything() {
    // RFC 9309: a 404 robots.txt imposes no restrictions (the old code deferred the start URL forever)
    let port = spawn_site_with(false);
    let data = tempfile::tempdir().unwrap();
    let out = crawl(port, data.path(), &[]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let xml = std::fs::read_to_string(data.path().join("sitemap.xml")).unwrap();
    assert_eq!(xml.matches("<url>").count(), 4, "{xml}");
}

#[test]
fn export_splits_into_an_index_when_over_the_cap() {
    let port = spawn_site();
    let data = tempfile::tempdir().unwrap();
    assert!(
        crawl(port, data.path(), &["--ignore-robots"])
            .status
            .success()
    );
    let index = data.path().join("sitemap.xml");
    let out = export(data.path(), &index, &["--max-urls-per-sitemap", "2"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let xml = std::fs::read_to_string(&index).unwrap();
    assert!(xml.contains("<sitemapindex"), "{xml}");
    assert_eq!(
        xml.matches("<sitemap>").count(),
        2,
        "4 URLs / cap 2 = 2 parts: {xml}"
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("across 2 parts"), "{stdout}");
}

#[test]
fn wipe_removes_the_data_directory() {
    let port = spawn_site();
    let data = tempfile::tempdir().unwrap();
    let dir = data.path().join("crawl");
    assert!(crawl(port, &dir, &["--ignore-robots"]).status.success());
    assert!(dir.exists());
    let out = bin()
        .args(["wipe", "--data-dir", dir.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(out.status.success());
    assert!(!dir.exists());
}

#[test]
fn usage_errors_exit_with_code_2() {
    let out = bin().args(["crawl"]).output().unwrap();
    assert_eq!(out.status.code(), Some(2), "missing --start-url");
    let out = bin().args(["no-such-command"]).output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    let out = bin().arg("--version").output().unwrap();
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("rust_sitemap"));
}

#[test]
fn export_on_empty_data_dir_writes_an_empty_valid_sitemap() {
    let data = tempfile::tempdir().unwrap();
    let xml_path = data.path().join("empty.xml");
    let out = export(data.path(), &xml_path, &[]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let xml = std::fs::read_to_string(&xml_path).unwrap();
    assert!(xml.contains("<urlset") && xml.contains("</urlset>"));
    assert_eq!(xml.matches("<url>").count(), 0);
}
