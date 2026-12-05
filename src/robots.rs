//! Robots.txt fetching and crawl-delay helpers so the crawler honors site policies.

use crate::network::HttpClient;
use crate::url_utils;
use std::time::SystemTime;

/// Robots.txt cache TTL in hours (24 hours by default per RFC 9309)
/// Used by is_stale() for cache validation (#31).
const ROBOTS_TTL_HOURS: u64 = 24;

/// Fetch robots.txt content for the domain so we can cache directives by hostname.
///
/// # Note
/// Callers re-fetch when `HostState::is_robots_txt_stale()` / `is_stale` is true (#31).
///
/// With a known `origin` (`scheme://host[:port]`, taken from the URLs the crawler actually queued) that origin is
/// used; otherwise https then http are tried. Per RFC 9309 §2.3.1.3 a 4xx answer means "no robots.txt" and yields
/// `Some("")` (crawl allowed); network errors and 5xx yield `None` (unreachable: stay cautious and retry).
pub async fn fetch_robots_txt(
    http: &HttpClient,
    domain: &str,
    origin: Option<&str>,
) -> Option<String> {
    let candidates: Vec<String> = match origin {
        Some(o) => vec![format!("{}/robots.txt", o.trim_end_matches('/'))],
        None => vec![
            format!("https://{}/robots.txt", domain),
            format!("http://{}/robots.txt", domain),
        ],
    };
    for robots_url in candidates {
        if let Ok(result) = http.fetch(&robots_url).await {
            match result.status_code {
                200 => return Some(result.content),
                400..=499 => return Some(String::new()),
                _ => {}
            }
        }
    }
    None
}

/// Fetch robots.txt for the host derived from a URL so seeders can stay compliant.
///
/// # Note
/// Callers re-fetch when `HostState::is_robots_txt_stale()` / `is_stale` is true (#31).
pub async fn fetch_robots_txt_from_url(http: &HttpClient, start_url: &str) -> Option<String> {
    let robots_url = url_utils::robots_url(start_url)?;

    match http.fetch(&robots_url).await {
        Ok(result) if result.status_code == 200 => Some(result.content),
        _ => None,
    }
}

/// Check if a cached robots.txt entry is stale based on fetch time.
/// Returns true if the entry should be re-fetched.
/// Currently used in tests; available for cache invalidation logic.
pub fn is_stale(now: SystemTime, fetched_at: SystemTime) -> bool {
    // If fetched_at is in the future (clock skew), treat as stale
    let elapsed = match now.duration_since(fetched_at) {
        Ok(duration) => duration,
        Err(_) => return true, // Future timestamp, treat as stale
    };

    let ttl_duration = std::time::Duration::from_secs(ROBOTS_TTL_HOURS * 3600);
    elapsed >= ttl_duration
}

/// Parse the maximum Crawl-delay (seconds) declared in a robots.txt body.
/// Returns None when no Crawl-delay directive is present.
pub fn parse_crawl_delay_secs(robots_txt: &str) -> Option<u64> {
    let mut max_delay: Option<u64> = None;
    for line in robots_txt.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let lower = line.to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("crawl-delay:") {
            let value = rest.trim();
            // Accept integers or floats (round up)
            if let Ok(secs) = value.parse::<u64>() {
                max_delay = Some(max_delay.map_or(secs, |m| m.max(secs)));
            } else if let Ok(f) = value.parse::<f64>()
                && f.is_finite()
                && f >= 0.0
            {
                let secs = f.ceil() as u64;
                max_delay = Some(max_delay.map_or(secs, |m| m.max(secs)));
            }
        }
    }
    max_delay
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn test_is_stale_fresh() {
        let now = SystemTime::now();
        let fetched_at = now;
        assert!(
            !is_stale(now, fetched_at),
            "Just-fetched entry should not be stale"
        );
    }

    #[test]
    fn test_is_stale_expired() {
        let now = SystemTime::now();
        let fetched_at = now - Duration::from_secs((ROBOTS_TTL_HOURS + 1) * 3600);
        assert!(is_stale(now, fetched_at), "Old entry should be stale");
    }

    #[test]
    fn test_is_stale_future() {
        let now = SystemTime::now();
        let fetched_at = now + Duration::from_secs(3600);
        assert!(
            is_stale(now, fetched_at),
            "Future timestamp should be treated as stale"
        );
    }

    #[test]
    fn test_parse_crawl_delay() {
        let body = "User-agent: *\nCrawl-delay: 2.5\nDisallow: /admin\n";
        assert_eq!(parse_crawl_delay_secs(body), Some(3));
        assert_eq!(parse_crawl_delay_secs("User-agent: *\n"), None);
    }

    #[test]
    fn test_ttl_constant_within_bounds() {
        const { assert!(ROBOTS_TTL_HOURS <= 48, "TTL should not exceed 48 hours") };
        const { assert!(ROBOTS_TTL_HOURS > 0, "TTL must be positive") };
    }
}
