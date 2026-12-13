//! High-performance HTTP client with content limits, pooling, and HTTP/2 optimizations.

use crate::config::Config;
use reqwest::{Client, Response};
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct HttpClient {
    client: Client,
    pub max_content_size: usize,
}

impl HttpClient {
    /// Create an HTTP client with the default content size limit.
    pub fn new(user_agent: String, timeout_secs: u64) -> Result<Self, FetchError> {
        Self::with_content_limit(user_agent, timeout_secs, Config::MAX_CONTENT_SIZE)
    }

    /// Create an HTTP client with a custom content size limit.
    pub fn with_content_limit(
        user_agent: String,
        timeout_secs: u64,
        max_content: usize,
    ) -> Result<Self, FetchError> {
        let client = Client::builder()
            .user_agent(&user_agent)
            .timeout(Duration::from_secs(timeout_secs))
            .pool_max_idle_per_host(Config::POOL_IDLE_PER_HOST)
            .pool_idle_timeout(Duration::from_secs(Config::POOL_IDLE_TIMEOUT_SECS))
            .tcp_nodelay(true)
            .tcp_keepalive(Duration::from_secs(60))
            .http2_adaptive_window(true)
            .http2_initial_stream_window_size(Some(2 * 1024 * 1024))
            .http2_initial_connection_window_size(Some(4 * 1024 * 1024))
            .http2_keep_alive_interval(Duration::from_secs(30))
            .http2_keep_alive_timeout(Duration::from_secs(10))
            .http2_keep_alive_while_idle(true);

        #[cfg(feature = "http3")]
        let client = {
            eprintln!("INFO: HTTP/3 support enabled");
            client
        };

        let client = client
            .build()
            .map_err(|e| FetchError::ClientBuildError(e.to_string()))?;

        Ok(Self {
            client,
            max_content_size: max_content,
        })
    }

    pub async fn fetch_stream(&self, url: &str) -> Result<Response, FetchError> {
        let response = self
            .client
            .get(url)
            .header(
                "Accept",
                "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            )
            .header("Accept-Language", "en-US,en;q=0.5")
            .send()
            .await
            .map_err(FetchError::from_reqwest_error)?;

        if let Some(content_length) = response.content_length()
            && content_length as usize > self.max_content_size
        {
            return Err(FetchError::ContentTooLarge(
                content_length as usize,
                self.max_content_size,
            ));
        }

        Ok(response)
    }

    pub async fn fetch(&self, url: &str) -> Result<FetchResult, FetchError> {
        let response = self.fetch_stream(url).await?;
        let status_code = response.status();

        let body_bytes = read_capped(response, self.max_content_size).await?;

        let content = String::from_utf8(body_bytes).map_err(|e| {
            FetchError::BodyError(format!("Invalid UTF-8 in response from {}: {}", url, e))
        })?;

        Ok(FetchResult {
            content,
            status_code: status_code.as_u16(),
        })
    }

    pub async fn fetch_bytes(&self, url: &str) -> Result<FetchBytesResult, FetchError> {
        let response = self.fetch_stream(url).await?;
        let status_code = response.status();

        let body_bytes = read_capped(response, self.max_content_size).await?;

        Ok(FetchBytesResult {
            content: body_bytes,
            status_code: status_code.as_u16(),
        })
    }
}

#[derive(Debug, Clone)]
pub struct FetchResult {
    pub content: String,
    pub status_code: u16,
}

#[derive(Debug, Clone)]
pub struct FetchBytesResult {
    pub content: Vec<u8>,
    pub status_code: u16,
}

/// Read a response body, stopping as soon as it passes `max` bytes. `Response::bytes` buffers the whole body
/// first, so the size check after it does not bound memory when the server sends no Content-Length (chunked).
pub async fn read_capped(response: Response, max: usize) -> Result<Vec<u8>, FetchError> {
    use futures_util::StreamExt;
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| FetchError::BodyError(e.to_string()))?;
        let total = body.len() + chunk.len();
        if total > max {
            return Err(FetchError::ContentTooLarge(total, max));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    #[error("Network error: {0}")]
    NetworkError(String),

    #[error("Connection refused - server not accepting connections")]
    ConnectionRefused,

    #[error("DNS resolution failed")]
    DnsError,

    #[error("SSL/TLS error - certificate or encryption issue")]
    SslError,

    #[error("Request timeout")]
    Timeout,

    #[error("Failed to read response body: {0}")]
    BodyError(String),

    #[error("Content too large: {0} bytes (max: {1} bytes)")]
    ContentTooLarge(usize, usize),

    #[error("Failed to build HTTP client: {0}")]
    ClientBuildError(String),

    #[error("Already locked")]
    AlreadyLocked,

    #[error("Failed to acquire network permit: semaphore closed")]
    PermitAcquisition,

    #[error("Timeout acquiring network permit after 30s")]
    PermitTimeout,

    #[error("Invalid UTF-8")]
    InvalidUtf8,

    #[error("HTML too large for parsing")]
    HtmlTooLarge,

    #[error("HTTP {0}: {1}")]
    HttpStatus(u16, String),
}

impl FetchError {
    /// Create FetchError from HTTP status code
    pub(crate) fn from_status_code(status_code: u16) -> Self {
        let description = match status_code {
            // 3xx Redirects
            301 => "Moved Permanently",
            302 => "Found (Temporary Redirect)",
            303 => "See Other",
            304 => "Not Modified",
            307 => "Temporary Redirect",
            308 => "Permanent Redirect",
            // 4xx Client Errors
            400 => "Bad Request",
            401 => "Unauthorized",
            403 => "Forbidden",
            404 => "Not Found",
            405 => "Method Not Allowed",
            406 => "Not Acceptable",
            408 => "Request Timeout",
            409 => "Conflict",
            410 => "Gone",
            429 => "Too Many Requests",
            // 5xx Server Errors
            500 => "Internal Server Error",
            502 => "Bad Gateway",
            503 => "Service Unavailable",
            504 => "Gateway Timeout",
            // Generic
            _ if (300..400).contains(&status_code) => "Redirect",
            _ if (400..500).contains(&status_code) => "Client Error",
            _ if (500..600).contains(&status_code) => "Server Error",
            _ => "Unknown Status",
        };
        FetchError::HttpStatus(status_code, description.to_string())
    }

    /// Convert reqwest::Error into FetchError.
    pub(crate) fn from_reqwest_error(error: reqwest::Error) -> Self {
        if error.is_timeout() {
            return FetchError::Timeout;
        }

        let error_msg_lower = error.to_string().to_lowercase();

        if error.is_connect() {
            if error_msg_lower.contains("connection refused") {
                return FetchError::ConnectionRefused;
            }
            if error_msg_lower.contains("dns")
                || error_msg_lower.contains("name resolution")
                || error_msg_lower.contains("no such host")
            {
                return FetchError::DnsError;
            }
        }

        if error_msg_lower.contains("certificate")
            || error_msg_lower.contains("ssl")
            || error_msg_lower.contains("tls")
        {
            return FetchError::SslError;
        }

        FetchError::NetworkError(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_fetch_invalid_url() {
        let client = HttpClient::new("TestBot/1.0".to_string(), 30)
            .expect("Failed to create client in test");

        let result = client.fetch("not-a-url").await;

        assert!(result.is_err());
    }

    /// Serves an endless chunked body with no Content-Length; returns the URL and a counter of
    /// bytes written. The writer stops once the client hangs up.
    async fn endless_chunked_server() -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let sent = std::sync::Arc::new(AtomicUsize::new(0));
        let sent2 = sent.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let sent = sent2.clone();
                tokio::spawn(async move {
                    let mut req = [0u8; 4096];
                    let _ = sock.read(&mut req).await;
                    let head = "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\n\
                                Transfer-Encoding: chunked\r\n\r\n";
                    if sock.write_all(head.as_bytes()).await.is_err() {
                        return;
                    }
                    let data = vec![b'a'; 64 * 1024];
                    let chunk = [
                        format!("{:x}\r\n", data.len()).into_bytes(),
                        data,
                        b"\r\n".to_vec(),
                    ]
                    .concat();
                    // Bounded so a broken client can't make the test run forever (1 GiB).
                    while sent.load(Ordering::Relaxed) < (1 << 30) {
                        if sock.write_all(&chunk).await.is_err() {
                            return;
                        }
                        sent.fetch_add(64 * 1024, Ordering::Relaxed);
                    }
                });
            }
        });
        (format!("http://{addr}/"), sent)
    }

    const CAP: usize = 256 * 1024;

    #[tokio::test]
    async fn body_without_content_length_is_capped_while_streaming() {
        let (url, sent) = endless_chunked_server().await;
        let client = HttpClient::with_content_limit("TestBot/1.0".into(), 30, CAP).unwrap();
        // download_body's path: fetch_stream, then read_capped with the client's limit.
        let res = tokio::time::timeout(Duration::from_secs(10), async {
            let resp = client.fetch_stream(&url).await?;
            assert!(resp.content_length().is_none());
            read_capped(resp, client.max_content_size).await
        })
        .await
        .expect("reading a no-Content-Length body must stop at the cap, not run until timeout");
        match res {
            Err(FetchError::ContentTooLarge(got, max)) => {
                assert_eq!(max, CAP);
                assert!(got > CAP && got <= CAP + 128 * 1024, "read {got} bytes");
            }
            other => panic!("expected ContentTooLarge, got {other:?}"),
        }
        assert!(sent.load(std::sync::atomic::Ordering::Relaxed) < 64 * 1024 * 1024);
    }

    #[tokio::test]
    async fn fetch_bytes_without_content_length_is_capped_while_streaming() {
        let (url, _sent) = endless_chunked_server().await;
        let client = HttpClient::with_content_limit("TestBot/1.0".into(), 30, CAP).unwrap();
        let res = tokio::time::timeout(Duration::from_secs(10), client.fetch_bytes(&url))
            .await
            .expect("fetch_bytes must stop at the cap, not run until timeout");
        assert!(
            matches!(res, Err(FetchError::ContentTooLarge(_, CAP))),
            "{res:?}"
        );
    }

    #[tokio::test]
    async fn test_http_client_creation() {
        let client = HttpClient::new("TestBot/1.0".to_string(), 30)
            .expect("Failed to create client in test");
        // Confirm the constructor honors MAX_CONTENT_SIZE so regressions surface in tests.
        assert_eq!(client.max_content_size, Config::MAX_CONTENT_SIZE);
    }
}
