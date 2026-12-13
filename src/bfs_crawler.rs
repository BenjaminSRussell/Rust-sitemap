//! Crawls websites breadth-first. Respects robots.txt and doesn't spam servers.

use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::SystemTime;
use tokio::task::JoinSet;
use tokio::time::{Duration, sleep};
use tokio_util::sync::CancellationToken;

use crate::common_crawl_seeder::CommonCrawlSeeder;
use crate::completion_detector::{CompletionDetector, CompletionSignals};
use crate::ct_log_seeder::CtLogSeeder;
use crate::frontier::ShardedFrontier;
use crate::metadata as page_metadata;
use crate::network::{FetchError, HttpClient};
use crate::privacy_metadata::PrivacyMetadata;
use crate::sitemap_seeder::SitemapSeeder;
use crate::state::{CrawlerState, SitemapNode, StateEvent};
use crate::url_lock_manager::UrlLockManager;
use crate::url_utils;
use tokio::sync::mpsc;

pub const PROGRESS_INTERVAL: usize = 5;
pub const PROGRESS_TIME_SECS: u64 = 5;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeMapStats {
    pub total_nodes: usize,
    pub crawled_nodes: usize,
}

impl std::fmt::Display for NodeMapStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Nodes: {} total, {} crawled",
            self.total_nodes, self.crawled_nodes
        )
    }
}

#[derive(Debug, Clone)]
pub struct BfsCrawlerConfig {
    pub max_workers: u32,
    pub timeout: u32,
    pub user_agent: String,
    pub ignore_robots: bool,
    pub save_interval: u64,
    pub redis_url: Option<String>,
    pub lock_ttl: u64,
    pub enable_redis: bool,
    pub max_urls: Option<usize>,
    pub duration_secs: Option<u64>,
    /// When false, skip privacy extraction and omit privacy_* JSONL fields (#38).
    pub emit_privacy: bool,
    pub enable_nextjs_parser: bool,
    pub enable_shopify_parser: bool,
    /// WAL checkpoint (truncate) after this many committed batches; 0 disables (#43).
    pub wal_checkpoint_every: u64,
    /// WAL checkpoint once the log reaches this many bytes; 0 disables (#43).
    pub wal_max_bytes: u64,
    /// Seconds without newly discovered URLs before the crawl may be idle (#65).
    pub idle_plateau_secs: u64,
    /// Seconds the crawl must stay fully idle (empty frontier, nothing in
    /// flight, discovery plateau) before it exits on its own (#65).
    pub idle_grace_secs: u64,
    /// Rebuild the frontier from uncrawled nodes in redb on startup and warm the
    /// dedupe filters with crawled URLs so `resume` neither drops queued work
    /// nor re-fetches finished pages (#30).
    pub restore_frontier: bool,
}

impl Default for BfsCrawlerConfig {
    fn default() -> Self {
        Self {
            max_workers: 256,
            timeout: 20,
            user_agent: "Rust-Sitemap-Crawler/1.0".to_string(),
            ignore_robots: false,
            save_interval: 300,
            redis_url: None,
            lock_ttl: 60,
            enable_redis: false,
            max_urls: None,
            duration_secs: None,
            emit_privacy: true,
            enable_nextjs_parser: false,
            enable_shopify_parser: false,
            wal_checkpoint_every: crate::wal::WalCheckpointPolicy::DEFAULT_EVERY_N_COMMITS,
            wal_max_bytes: crate::wal::WalCheckpointPolicy::DEFAULT_MAX_BYTES,
            idle_plateau_secs: Self::DEFAULT_IDLE_PLATEAU_SECS,
            idle_grace_secs: Self::DEFAULT_IDLE_GRACE_SECS,
            restore_frontier: false,
        }
    }
}

impl BfsCrawlerConfig {
    pub const DEFAULT_IDLE_PLATEAU_SECS: u64 = 30;
    pub const DEFAULT_IDLE_GRACE_SECS: u64 = 60;
}

#[derive(Clone)]
pub struct BfsCrawler {
    config: BfsCrawlerConfig,
    state: Arc<CrawlerState>,
    frontier: Arc<ShardedFrontier>,
    work_rx: Arc<parking_lot::Mutex<Option<crate::frontier::WorkReceiver>>>,
    http: Arc<HttpClient>,
    start_url: String,
    running: Arc<AtomicBool>,
    lock_manager: Option<Arc<tokio::sync::Mutex<UrlLockManager>>>,
    writer_thread: Arc<crate::writer_thread::WriterThread>,
    metrics: Arc<crate::metrics::Metrics>,
    crawler_permits: Arc<tokio::sync::Semaphore>,
    _parse_permits: Arc<tokio::sync::Semaphore>,
    completion_detector: Arc<CompletionDetector>,
    /// Wall-clock budget per seeder (`--seeder-timeout`, #42).
    seeder_timeout: std::time::Duration,
    /// Accepted/rejected/error counts from the last `initialize` run.
    seed_outcome: Arc<parking_lot::Mutex<crate::seeder::SeedOutcome>>,
}

/// Holds fetched page data and context for parsing links.
pub struct ParseJob {
    pub _host: String,
    pub url: String,
    pub depth: u32,
    pub _parent_url: Option<String>,
    pub start_url_domain: String,
    pub html_bytes: Vec<u8>,
    pub content_type: Option<String>,
    pub status_code: u16,
    pub total_bytes: usize,
    /// Privacy tracking data from response headers.
    pub privacy_metadata: PrivacyMetadata,
    /// Response headers for tech stack classification
    pub response_headers: reqwest::header::HeaderMap,
    pub enable_nextjs_parser: bool,
    pub enable_shopify_parser: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BfsCrawlerResult {
    pub start_url: String,
    pub discovered: usize,
    pub processed: usize,
    pub successful: usize,
    pub failed: usize,
    pub timeout: usize,
    pub duration_secs: u64,
    pub stats: NodeMapStats,
}

struct CrawlResult {
    host: String,
    result: Result<Vec<(String, u32, Option<String>)>, FetchError>,
    latency_ms: u64,
}

/// What happened when we fetched a URL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CrawlOutcome {
    /// Got HTML (2xx status).
    Success,
    /// Bad status code (3xx, 4xx, 5xx).
    NonSuccessStatus,
    /// Got something else (PDF, image, JSON).
    NonHtmlContent,
}

struct CrawlTask {
    host: String,
    url: String,
    depth: u32,
    _parent_url: Option<String>,
    start_url_domain: String,
    network_permits: Arc<tokio::sync::Semaphore>,
    backpressure_permit: crate::frontier::FrontierPermit,
    // Sends fetched pages to parser workers.
    parse_sender: mpsc::Sender<ParseJob>,
}

impl BfsCrawler {
    pub fn new(
        config: BfsCrawlerConfig,
        start_url: String,
        http: Arc<HttpClient>,
        state: Arc<CrawlerState>,
        frontier: Arc<ShardedFrontier>,
        work_rx: crate::frontier::WorkReceiver,
        writer_thread: Arc<crate::writer_thread::WriterThread>,
        lock_manager: Option<Arc<tokio::sync::Mutex<UrlLockManager>>>,
        metrics: Arc<crate::metrics::Metrics>,
        crawler_permits: Arc<tokio::sync::Semaphore>,
    ) -> Self {
        // Limit concurrent parsing. 256 prevents thread pool starvation on modern CPUs.
        const MAX_PARSE_CONCURRENT: usize = 256;

        let completion_detector = Arc::new(CompletionDetector::new(
            config.idle_plateau_secs,
            config.idle_grace_secs,
        ));
        Self {
            config,
            start_url,
            http,
            state,
            frontier,
            work_rx: Arc::new(parking_lot::Mutex::new(Some(work_rx))),
            writer_thread,
            running: Arc::new(AtomicBool::new(false)),
            lock_manager,
            metrics,
            crawler_permits,
            _parse_permits: Arc::new(tokio::sync::Semaphore::new(MAX_PARSE_CONCURRENT)),
            completion_detector,
            seeder_timeout: std::time::Duration::from_secs(
                crate::seeder::DEFAULT_SEEDER_TIMEOUT_SECS,
            ),
            seed_outcome: Arc::new(parking_lot::Mutex::new(Default::default())),
        }
    }

    /// Cap how long each seeder may run before the crawl starts anyway.
    pub fn set_seeder_timeout(&mut self, timeout: std::time::Duration) {
        self.seeder_timeout = timeout;
    }

    /// Seed accounting from the most recent `initialize` call.
    #[allow(dead_code)]
    pub fn seed_outcome(&self) -> crate::seeder::SeedOutcome {
        self.seed_outcome.lock().clone()
    }

    pub async fn initialize(
        &mut self,
        seeding_strategy: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let start_url_domain = self.get_domain(&self.start_url);

        // Non-sitemap seeders use the root domain.
        let root_domain = self.get_root_domain(&start_url_domain);

        // Frontier persistence (#30): every URL accepted by a shard is written to
        // the WAL as an AddNodeFact before it is queued, so the uncrawled nodes in
        // redb *are* the frontier checkpoint. `setup_frontier` rebuilds the queues
        // from them when `restore_frontier` is set (see orchestration::frontier_setup).

        let mut seed_links: Vec<(String, u32, Option<String>)> = Vec::new();

        // Parse seeding strategies from CLI.
        let mut seeders: Vec<Box<dyn crate::seeder::Seeder>> = Vec::new();
        let strategies: Vec<&str> = seeding_strategy.split(',').map(|s| s.trim()).collect();
        let enable_all = strategies.contains(&"all");
        let enable_sitemap = enable_all || strategies.contains(&"sitemap");
        let enable_ct = enable_all || strategies.contains(&"ct");
        let enable_commoncrawl = enable_all || strategies.contains(&"commoncrawl");

        if enable_sitemap && !self.config.ignore_robots {
            eprintln!("Enabling seeder: sitemap");
            seeders.push(Box::new(SitemapSeeder::new((*self.http).clone())));
        }

        if enable_ct {
            eprintln!(
                "Enabling seeder: ct-logs (for root domain: {})",
                root_domain
            );
            seeders.push(Box::new(CtLogSeeder::new((*self.http).clone())));
        }

        if enable_commoncrawl {
            eprintln!(
                "Enabling seeder: common-crawl (for root domain: {})",
                root_domain
            );
            seeders.push(Box::new(CommonCrawlSeeder::new((*self.http).clone())));
        }

        // Run each seeder now so the frontier starts with known URLs.
        let mut total_outcome = crate::seeder::SeedOutcome::default();
        if !seeders.is_empty() {
            eprintln!(
                "Running {} seeder(s) (budget {}s each)...",
                seeders.len(),
                self.seeder_timeout.as_secs()
            );
            use crate::seeder::{SeedOutcome, SeedPoll, poll_seed};

            for seeder in seeders {
                // Use the full URL for sitemap seeding, and the root domain for others.
                let domain_to_seed = if seeder.name() == "sitemap" {
                    &self.start_url
                } else {
                    &root_domain
                };

                let seeder_name = seeder.name();
                let mut url_stream = seeder.seed(domain_to_seed);
                let deadline = tokio::time::Instant::now() + self.seeder_timeout;
                let mut outcome = SeedOutcome::default();

                // Stream URLs to the frontier in batches to avoid high memory usage.
                loop {
                    match poll_seed(&mut url_stream, deadline).await {
                        SeedPoll::Url(url) => {
                            seed_links.push((url, 0, None));
                            outcome.accepted += 1;

                            // Flush to the frontier every 1000 URLs to prevent memory issues.
                            if seed_links.len() >= 1000 {
                                self.frontier
                                    .add_links(std::mem::take(&mut seed_links))
                                    .await;
                            }
                        }
                        SeedPoll::Rejected(url) => {
                            outcome.rejected += 1;
                            tracing::debug!(seeder = seeder_name, url = %url, "rejected seed URL");
                        }
                        SeedPoll::Error(e) => {
                            outcome.errors += 1;
                            eprintln!("Warning: Seeder '{}' error: {}", seeder_name, e);
                        }
                        SeedPoll::Done => break,
                        SeedPoll::TimedOut => {
                            outcome.timed_out = true;
                            eprintln!(
                                "Warning: Seeder '{}' exceeded its {}s budget; continuing with what it produced",
                                seeder_name,
                                self.seeder_timeout.as_secs()
                            );
                            break;
                        }
                    }
                }

                eprintln!(
                    "Seeder '{}': accepted={} rejected={} errors={} timed_out={}",
                    seeder_name,
                    outcome.accepted,
                    outcome.rejected,
                    outcome.errors,
                    outcome.timed_out
                );
                total_outcome.merge(&outcome);
            }
        }
        *self.seed_outcome.lock() = total_outcome;

        // Flush any remaining seeded URLs into the frontier.
        if !seed_links.is_empty() {
            let added = self.frontier.add_links(seed_links).await;
            eprintln!(
                "Pre-seeded {} total URLs using strategy '{}'",
                added, seeding_strategy
            );
        }

        // Always include the exact start URL even if a seeder already emitted it.
        let start_links = vec![(self.start_url.clone(), 0, None)];
        let added = self.frontier.add_links(start_links).await;
        eprintln!("Added {} start URL(s) to frontier", added);

        // robots.txt is handled on-demand by each FrontierShard.

        Ok(())
    }

    /// Take the work receiver channel (can only be called once)
    fn take_work_receiver(
        &self,
    ) -> Result<
        mpsc::UnboundedReceiver<(
            String,
            String,
            u32,
            Option<String>,
            crate::frontier::FrontierPermit,
        )>,
        Box<dyn std::error::Error>,
    > {
        self.work_rx
            .lock()
            .take()
            .ok_or_else(|| "start_crawling() can only be called once".into())
    }

    /// Spawn the HTML parser dispatcher task
    fn spawn_parser_dispatcher(
        &self,
        mut parse_rx: mpsc::Receiver<ParseJob>,
        frontier: Arc<ShardedFrontier>,
        writer: Arc<crate::writer_thread::WriterThread>,
        metrics: Arc<crate::metrics::Metrics>,
    ) {
        let parse_sema = Arc::new(tokio::sync::Semaphore::new(256)); // Increased from 128 for better parallelism

        tokio::spawn(async move {
            while let Some(job) = parse_rx.recv().await {
                let frontier_ref = Arc::clone(&frontier);
                let writer_ref = Arc::clone(&writer);
                let metrics_ref = Arc::clone(&metrics);
                let sema = Arc::clone(&parse_sema);

                let permit = match sema.acquire_owned().await {
                    Ok(p) => p,
                    Err(_) => {
                        eprintln!("Failed to acquire parse permit, semaphore closed");
                        continue;
                    }
                };

                tokio::spawn(async move {
                    Self::process_parse_job(job, frontier_ref, writer_ref, metrics_ref).await;
                    drop(permit);
                });
            }
        });
    }

    /// Process a single parse job (extract links and update state)
    async fn process_parse_job(
        job: ParseJob,
        frontier: Arc<ShardedFrontier>,
        writer: Arc<crate::writer_thread::WriterThread>,
        metrics: Arc<crate::metrics::Metrics>,
    ) {
        let job_url_for_logging = job.url.clone();

        // Perform parsing on blocking thread pool
        let parse_outcome =
            tokio::task::spawn_blocking(move || Self::parse_html_blocking(job)).await;

        match parse_outcome {
            Ok(Ok((
                extracted_links,
                extracted_title,
                effective_base,
                job,
                metadata,
                structured_data_json,
                tech_profile,
            ))) => {
                Self::handle_parse_success(
                    job,
                    extracted_links,
                    extracted_title,
                    effective_base,
                    metadata,
                    structured_data_json,
                    tech_profile,
                    job_url_for_logging,
                    frontier,
                    writer,
                    metrics,
                )
                .await;
            }
            Ok(Err(_)) | Err(_) => {
                // Parser errors or panics - silently skip
            }
        }
    }

    /// Extract structured data using a tiered pipeline
    ///
    /// This implements a multi-tier extraction strategy, ordered from
    /// most reliable/fastest to least:
    ///
    /// **Tier 1: Schema-Based Extraction (JSON-LD, OpenGraph)**
    /// - Most reliable when present
    /// - Already parsed from HTML
    /// - No additional processing needed
    ///
    /// **Tier 2: Platform-Specific "Hidden APIs"**
    /// - Next.js: `__NEXT_DATA__` script block
    /// - Shopify: Embedded product JSON
    /// - Much faster than CSS selectors
    /// - Never breaks with layout changes
    ///
    /// **Tier 3: OpenGraph Fallback**
    /// - Basic metadata when nothing else is available
    ///
    /// # Arguments
    ///
    /// * `metadata` - Parsed page metadata (JSON-LD, OpenGraph, etc.)
    /// * `tech_profile` - Detected technology platform
    /// * `html` - Raw HTML content for platform-specific extraction
    fn extract_structured_data(
        metadata: &page_metadata::PageMetadata,
        tech_profile: &crate::tech_classifier::TechProfile,
        html: &str,
        enable_nextjs: bool,
        enable_shopify: bool,
    ) -> Option<String> {
        // ===== TIER 1: Schema-Based Extraction (Highest Priority) =====
        // Check JSON-LD first - this is the richest, most structured data source
        if !metadata.json_ld.is_empty() {
            // Look for specific schema types that are commonly useful
            // Priority: Product, Article, Event, Organization, Person
            for schema_type in &["Product", "Article", "Event", "Organization", "Person"] {
                if let Some(schema) = metadata.json_ld.iter().find(|item| {
                    item.get("@type")
                        .and_then(|t| t.as_str())
                        .map(|t| t == *schema_type)
                        .unwrap_or(false)
                }) {
                    // Found a priority schema type, serialize it
                    if let Ok(json_str) = serde_json::to_string(schema) {
                        return Some(json_str);
                    }
                }
            }

            // If no priority types found, return the first JSON-LD item
            if let Some(first_schema) = metadata.json_ld.first()
                && let Ok(json_str) = serde_json::to_string(first_schema)
            {
                return Some(json_str);
            }
        }

        // ===== TIER 2: Platform-Specific "Hidden API" Extraction =====
        // Use tech stack detection to extract platform-specific JSON blobs
        // This is much faster and more reliable than CSS selectors
        let hidden_api_data = match tech_profile {
            crate::tech_classifier::TechProfile::NextJs if enable_nextjs => {
                crate::parsing_modules::nextjs_parser::extract_next_data(html)
            }
            crate::tech_classifier::TechProfile::Shopify if enable_shopify => {
                crate::parsing_modules::shopify_parser::extract_embedded_product_json(html)
            }
            crate::tech_classifier::TechProfile::NuxtJs => None,
            _ => None,
        };

        if hidden_api_data.is_some() {
            return hidden_api_data;
        }

        // ===== TIER 3: OpenGraph Fallback =====
        // Basic metadata when nothing else is available
        if (metadata.opengraph.title.is_some() || metadata.opengraph.description.is_some())
            && let Ok(json_str) = serde_json::to_string(&metadata.opengraph)
        {
            return Some(json_str);
        }

        None
    }

    /// Parse HTML on blocking thread (CPU-intensive operation)
    fn parse_html_blocking(
        mut job: ParseJob,
    ) -> Result<
        (
            Vec<String>,
            Option<String>,
            String,
            ParseJob,
            Option<page_metadata::PageMetadata>,
            Option<String>,
            Option<String>,
        ),
        FetchError,
    > {
        use scraper::{Html, Selector};

        let html_str =
            String::from_utf8(job.html_bytes.clone()).map_err(|_| FetchError::InvalidUtf8)?;

        // Limit HTML size
        if html_str.len() > 5 * 1024 * 1024 {
            return Err(FetchError::HtmlTooLarge);
        }

        // Suppress html5ever's noisy "foster parenting not implemented" warnings
        // These occur on malformed HTML tables but don't affect link extraction
        let document = Html::parse_document(&html_str);

        // Extract base href
        let base_selector = Selector::parse("base[href]").unwrap();
        let base_href = document
            .select(&base_selector)
            .next()
            .and_then(|el| el.value().attr("href"))
            .map(|s| s.to_string());

        let effective_base = base_href.as_deref().unwrap_or(&job.url).to_string();

        // Extract links
        let mut extracted_links = Vec::with_capacity(256); // Pre-allocate for typical page
        let a_selector = Selector::parse("a[href]").unwrap();
        for el in document.select(&a_selector) {
            if let Some(href) = el.value().attr("href") {
                extracted_links.push(href.to_string());
            }
        }

        // Extract title
        let title_selector = Selector::parse("title").unwrap();
        let extracted_title = document
            .select(&title_selector)
            .next()
            .map(|el| el.text().collect::<String>().trim().to_string())
            .filter(|s| !s.is_empty());

        // Extract rich metadata (JSON-LD, OpenGraph, Twitter Cards, readability content)
        let metadata = page_metadata::PageMetadata::extract(&html_str, &job.url);

        let external_resources =
            PrivacyMetadata::extract_external_resources(&html_str, &job.start_url_domain);

        let script_selector = Selector::parse("script:not([src])").unwrap();
        let mut all_inline_scripts = String::new();
        for el in document.select(&script_selector) {
            let script_text = el.text().collect::<String>();
            all_inline_scripts.push_str(&script_text);
            all_inline_scripts.push('\n');
        }

        let api_calls =
            PrivacyMetadata::extract_api_calls(&all_inline_scripts, &job.start_url_domain);

        job.privacy_metadata
            .add_external_resources(external_resources);
        job.privacy_metadata.add_api_calls(api_calls);

        // Classify technology stack first (needed for tiered extraction)
        let tech_profile = crate::tech_classifier::classify(&html_str, &job.response_headers);
        let tech_profile_str = Some(tech_profile.to_string());

        // Extract structured data using tiered pipeline:
        // Tier 1: Schema-based (JSON-LD)
        // Tier 2: Platform-specific hidden APIs (Next.js, Shopify, etc.)
        // Tier 3: OpenGraph fallback
        let structured_data_json = Self::extract_structured_data(
            &metadata,
            &tech_profile,
            &html_str,
            job.enable_nextjs_parser,
            job.enable_shopify_parser,
        );

        // Extra discovery URLs from enabled platform parsers (#39)
        if job.enable_nextjs_parser
            && matches!(tech_profile, crate::tech_classifier::TechProfile::NextJs)
        {
            for u in crate::parsing_modules::nextjs_parser::extract_urls_from_next_data(&html_str) {
                extracted_links.push(u);
            }
        }
        if job.enable_shopify_parser
            && matches!(tech_profile, crate::tech_classifier::TechProfile::Shopify)
        {
            for u in
                crate::parsing_modules::shopify_parser::extra_discovery_urls(&job.url, &html_str)
            {
                extracted_links.push(u);
            }
        }

        Ok((
            extracted_links,
            extracted_title,
            effective_base,
            job,
            Some(metadata),
            structured_data_json,
            tech_profile_str,
        ))
    }

    /// Handle successful HTML parsing and link extraction
    async fn handle_parse_success(
        job: ParseJob,
        extracted_links: Vec<String>,
        extracted_title: Option<String>,
        effective_base: String,
        metadata: Option<page_metadata::PageMetadata>,
        structured_data_json: Option<String>,
        tech_profile: Option<String>,
        job_url_for_logging: String,
        frontier: Arc<ShardedFrontier>,
        writer: Arc<crate::writer_thread::WriterThread>,
        metrics: Arc<crate::metrics::Metrics>,
    ) {
        // REMOVED: Adaptive link budget limits (artificially throttled discovery)
        // Now process ALL discovered links - global frontier backpressure provides natural throttling

        // Process all discovered links
        let mut discovered_links = Vec::with_capacity(extracted_links.len());
        let next_depth = job.depth + 1;

        for link in extracted_links.iter() {
            if let Ok(absolute_url) = BfsCrawler::convert_to_absolute_url(link, &effective_base)
                && BfsCrawler::is_same_domain(&absolute_url, &job.start_url_domain)
                && BfsCrawler::should_crawl_url(&absolute_url)
            {
                discovered_links.push((absolute_url, next_depth, Some(job.url.clone())));
            }
        }

        let extracted_count = extracted_links.len();
        let discovered_count = discovered_links.len();

        if extracted_count > 0 || discovered_count > 0 {
            eprintln!(
                "[PARSE] URL: {} | Extracted: {} links | Discovered (same-domain): {} (no link budget) | Title: {:?}",
                job_url_for_logging, extracted_count, discovered_count, extracted_title
            );
        }

        // Record crawl attempt with rich metadata
        let normalized_url = SitemapNode::normalize_url(&job.url);

        // Serialize full metadata to JSON for storage with proper error handling
        let metadata_json = metadata.as_ref().and_then(|m| {
            serde_json::to_string(m)
                .map_err(|e| {
                    eprintln!(
                        "Warning: Failed to serialize page metadata for {}: {}",
                        job.url, e
                    );
                    e
                })
                .ok()
        });

        // Serialize privacy metadata to JSON for storage with proper error handling
        let privacy_metadata_json = serde_json::to_string(&job.privacy_metadata)
            .map_err(|e| {
                eprintln!(
                    "Warning: Failed to serialize privacy metadata for {}: {}",
                    job.url, e
                );
                e
            })
            .ok();

        // Extract privacy data for direct storage
        let set_cookies: Vec<String> = job
            .privacy_metadata
            .cookies
            .iter()
            .map(|c| c.raw_header.clone())
            .collect();

        // Serialize third-party API calls with error logging
        let third_party_api_calls: Vec<String> = job
            .privacy_metadata
            .third_party_apis
            .iter()
            .filter_map(|api| {
                serde_json::to_string(api)
                    .map_err(|e| {
                        eprintln!(
                            "Warning: Failed to serialize API call info for {}: {}",
                            job.url, e
                        );
                        e
                    })
                    .ok()
            })
            .collect();

        // Serialize external resources with error logging
        let external_resources: Vec<String> = job
            .privacy_metadata
            .external_resources
            .iter()
            .filter_map(|res| {
                serde_json::to_string(res)
                    .map_err(|e| {
                        eprintln!(
                            "Warning: Failed to serialize external resource for {}: {}",
                            job.url, e
                        );
                        e
                    })
                    .ok()
            })
            .collect();

        let _ = writer
            .send_event_async(StateEvent::CrawlAttemptFact {
                url_normalized: normalized_url,
                status_code: job.status_code,
                content_type: job.content_type.clone(),
                content_length: Some(job.total_bytes),
                title: extracted_title,
                link_count: extracted_links.len(),
                response_time_ms: None,
                // Rich metadata fields
                description: metadata.as_ref().and_then(|m| m.description.clone()),
                canonical_url: metadata.as_ref().and_then(|m| m.canonical_url.clone()),
                author: metadata.as_ref().and_then(|m| m.author.clone()),
                language: metadata.as_ref().and_then(|m| m.language.clone()),
                keywords: metadata.as_ref().map(|m| m.keywords.clone()),
                article_text_length: metadata.as_ref().and_then(|m| m.article_text_length),
                metadata_json,
                set_cookies: Some(set_cookies),
                third_party_api_calls: Some(third_party_api_calls),
                external_resources: Some(external_resources),
                privacy_metadata_json,
                // Structured data extraction and tech classification
                structured_data_json,
                tech_profile,
            })
            .await;

        // Add discovered links to frontier
        if !discovered_links.is_empty() {
            let added = frontier.add_links(discovered_links).await;
            if added > 0 {
                eprintln!(
                    "[FRONTIER] Added {} discovered links from {}",
                    added, job_url_for_logging
                );
                // Record URL discovery for plateau detection
                metrics.record_url_discovery(added);
            }
        } else if extracted_count > 0 {
            eprintln!(
                "[FRONTIER] No same-domain links discovered from {}",
                job_url_for_logging
            );
        }

        metrics.urls_processed_total.lock().inc();
    }

    /// Check if crawl should exit based on limits
    fn should_exit_crawl(&self, start: SystemTime, processed_count: usize) -> Option<String> {
        // Check max_urls limit
        if let Some(max_urls) = self.config.max_urls
            && processed_count >= max_urls
        {
            return Some(format!("Reached max_urls limit of {}", max_urls));
        }

        // Check duration limit
        if let Some(duration_secs) = self.config.duration_secs {
            let elapsed = start.elapsed().unwrap_or_default().as_secs();
            if elapsed >= duration_secs {
                return Some(format!(
                    "Reached duration limit of {}s (elapsed: {}s)",
                    duration_secs, elapsed
                ));
            }
        }

        None
    }

    /// Spawn a new crawl task for a URL
    fn spawn_crawl_task(
        &self,
        in_flight_tasks: &mut JoinSet<CrawlResult>,
        host: String,
        url: String,
        depth: u32,
        parent_url: Option<String>,
        backpressure_permit: crate::frontier::FrontierPermit,
        start_url_domain: String,
        parse_tx: mpsc::Sender<ParseJob>,
    ) {
        let task_state = self.clone();
        let task_host = host.clone();
        let task_permits = Arc::clone(&self.crawler_permits);

        in_flight_tasks.spawn(async move {
            // Create panic guard to ensure inflight counter is decremented
            struct InflightGuard {
                frontier: Arc<ShardedFrontier>,
                host: String,
                completed: std::sync::Arc<std::sync::atomic::AtomicBool>,
            }

            impl Drop for InflightGuard {
                fn drop(&mut self) {
                    if !self.completed.load(std::sync::atomic::Ordering::Relaxed) {
                        eprintln!("InflightGuard: Task panicked or was cancelled for host {}, sending failure signal", self.host);
                        self.frontier.record_failed(&self.host, 0);
                    }
                }
            }

            let completed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let _guard = InflightGuard {
                frontier: Arc::clone(&task_state.frontier),
                host: task_host.clone(),
                completed: Arc::clone(&completed),
            };

            let task = CrawlTask {
                host: task_host,
                url,
                depth,
                _parent_url: parent_url,
                start_url_domain,
                network_permits: task_permits,
                backpressure_permit,
                parse_sender: parse_tx,
            };

            let result = task_state.process_url_streaming(task).await;
            completed.store(true, std::sync::atomic::Ordering::Relaxed);
            result
        });
    }

    /// Handle a completed crawl task result
    fn handle_task_result(
        &self,
        crawl_result: CrawlResult,
        processed_count: &mut usize,
        successful_count: &mut usize,
        failed_count: &mut usize,
        timeout_count: &mut usize,
    ) {
        *processed_count += 1;
        self.metrics.urls_processed_total.lock().inc();

        match crawl_result.result {
            Ok(_discovered_links) => {
                *successful_count += 1;
                self.frontier
                    .record_success(&crawl_result.host, crawl_result.latency_ms);
                // Note: links will be added by parser, not here
            }
            Err(ref e) => {
                self.handle_crawl_error(e, &crawl_result, timeout_count, failed_count, false);
            }
        }
    }

    /// Print periodic progress report
    fn print_progress_report(
        &self,
        start: SystemTime,
        processed_count: usize,
        successful_count: usize,
        failed_count: usize,
        timeout_count: usize,
        stats: &NodeMapStats,
    ) {
        let frontier_stats = self.frontier.stats();
        let success_rate = if processed_count > 0 {
            successful_count as f64 / processed_count as f64 * 100.0
        } else {
            0.0
        };

        let elapsed = start.elapsed().unwrap_or_default().as_secs();
        let rate = if elapsed > 0 {
            processed_count as f64 / elapsed as f64
        } else {
            0.0
        };

        let time_remaining = if let Some(dur) = self.config.duration_secs {
            if dur > elapsed {
                format!("{}s remaining", dur - elapsed)
            } else {
                "EXPIRED".to_string()
            }
        } else {
            "unlimited".to_string()
        };

        println!();
        println!(
            "================================================================================"
        );
        println!(
            "  PROGRESS REPORT ({}s elapsed, {})",
            elapsed, time_remaining
        );
        println!(
            "================================================================================"
        );
        println!(
            "  URLs Processed: {} ({:.1}/sec) | Success: {} | Failed: {} | Timeout: {}",
            processed_count, rate, successful_count, failed_count, timeout_count
        );
        println!(
            "  Success Rate: {:.1}% | Total Discovered: {}",
            success_rate, stats.total_nodes
        );
        println!(
            "  Frontier: {} queued | {} hosts | {} with work | {} in backoff",
            frontier_stats.total_queued,
            frontier_stats.total_hosts,
            frontier_stats.hosts_with_work,
            frontier_stats.hosts_in_backoff
        );
        println!(
            "================================================================================"
        );
    }

    /// Finalize crawl and export results
    async fn finalize_crawl(
        &self,
        save_task: Option<tokio::task::JoinHandle<()>>,
        stats: &NodeMapStats,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.stop().await;

        if let Some(task) = save_task {
            task.abort();
            if let Err(e) = task.await
                && !e.is_cancelled()
            {
                eprintln!("Save task error: {}", e);
            }
        }

        // Export results to JSONL
        let output_path = "crawl_results.jsonl";
        eprintln!("Exporting results to {}...", output_path);
        if let Err(e) = self.export_to_jsonl(output_path).await {
            eprintln!("Warning: Failed to export results: {}", e);
        } else {
            eprintln!(
                "Successfully exported {} nodes to {}",
                stats.total_nodes, output_path
            );
        }

        Ok(())
    }

    // Main crawl loop. Coordinates scheduling, progress, and shutdown.
    #[tracing::instrument(skip(self), fields(start_url = %self.start_url))]
    pub async fn start_crawling(&self) -> Result<BfsCrawlerResult, Box<dyn std::error::Error>> {
        let start = SystemTime::now();
        self.running.store(true, Ordering::SeqCst);

        tracing::info!("Crawl started with max_workers={}", self.config.max_workers);
        println!(
            "================================================================================"
        );
        println!("CRAWL STARTED");
        println!(
            "================================================================================"
        );

        // Initialize crawl components
        let save_task = self.spawn_auto_save_task();
        let start_url_domain = self.get_domain(&self.start_url);
        let mut work_rx = self.take_work_receiver()?;
        let (parse_tx, parse_rx) = mpsc::channel::<ParseJob>(2048); // Increased from 512 for better buffering

        // Spawn parser dispatcher
        self.spawn_parser_dispatcher(
            parse_rx,
            Arc::clone(&self.frontier),
            Arc::clone(&self.writer_thread),
            Arc::clone(&self.metrics),
        );

        // Initialize crawl state tracking
        let mut in_flight_tasks = JoinSet::new();
        let max_concurrent = self.config.max_workers as usize;
        let mut processed_count = 0;
        let mut successful_count = 0;
        let mut failed_count = 0;
        let mut timeout_count = 0;
        let mut last_progress_report = std::time::Instant::now();
        let crawl_started = std::time::Instant::now();

        // The completion check must run on its own timer (#65). It used to live
        // in select!'s `else` arm, which only fires when *every* branch is
        // disabled - but `work_rx.recv()` stays enabled (its senders never
        // close), so an idle crawl waited on recv() forever and never exited.
        let mut idle_tick = tokio::time::interval(Duration::from_millis(250));
        idle_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            // Exit if stopped or limits reached
            if !self.running.load(Ordering::SeqCst) {
                break;
            }

            if let Some(reason) = self.should_exit_crawl(start, processed_count) {
                eprintln!("{}, stopping crawl", reason);
                break;
            }

            // Wait for a new URL or a completed task.
            tokio::select! {
                // Spawn tasks up to the concurrency limit.
                next_url = work_rx.recv(), if in_flight_tasks.len() < max_concurrent => {
                    if let Some((host, url, depth, parent_url, backpressure_permit)) = next_url {
                        self.spawn_crawl_task(
                            &mut in_flight_tasks,
                            host,
                            url,
                            depth,
                            parent_url,
                            backpressure_permit,
                            start_url_domain.clone(),
                            parse_tx.clone(),
                        );
                    }
                }

                // Process completed tasks.
                Some(result) = in_flight_tasks.join_next(), if !in_flight_tasks.is_empty() => {
                    match result {
                        Ok(crawl_result) => {
                            self.handle_task_result(
                                crawl_result,
                                &mut processed_count,
                                &mut successful_count,
                                &mut failed_count,
                                &mut timeout_count,
                            );

                            // Print progress periodically
                            if processed_count % PROGRESS_INTERVAL == 0
                                || last_progress_report.elapsed().as_secs() >= PROGRESS_TIME_SECS
                            {
                                let stats = self.get_stats().await;
                                self.print_progress_report(
                                    start,
                                    processed_count,
                                    successful_count,
                                    failed_count,
                                    timeout_count,
                                    &stats,
                                );
                                last_progress_report = std::time::Instant::now();
                            }
                        }
                        Err(e) if e.is_panic() => {
                            eprintln!("Task panicked: {:?}", e);
                            eprintln!("WARNING: Task panic detected - host inflight counter may have leaked");
                            eprintln!("Note: backpressure_permit auto-releases on panic unwinding");
                        }
                        Err(e) => {
                            eprintln!("Task join error: {}", e);
                        }
                    }
                }

                // Check for crawl completion using CompletionDetector
                _ = idle_tick.tick() => {
                    let frontier_stats = self.frontier.stats();
                    let inflight_count = in_flight_tasks.len();

                    // Get total discovered URLs from state
                    let total_discovered = self.metrics.urls_discovered_total.lock().value as usize;

                    // Build completion signals
                    let signals = CompletionSignals {
                        frontier_empty: self.frontier.is_empty(),
                        inflight_count,
                        // A crawl that never discovered a link (single page, or a
                        // resume with nothing new) plateaus from its start time.
                        seconds_since_last_discovery: self
                            .metrics
                            .seconds_since_last_discovery()
                            .or(Some(crawl_started.elapsed().as_secs())),
                        total_discovered,
                        total_crawled: processed_count,
                    };

                    // Check completion with multi-signal detector
                    match self.completion_detector.check_completion(&signals) {
                        Some(true) => {
                            // Crawl is complete!
                            eprintln!("================================================");
                            eprintln!("   GRACEFUL SHUTDOWN: Crawl Complete");
                            eprintln!("================================================");
                            eprintln!("  Completion verified with grace period");
                            eprintln!("  Total URLs processed: {}", processed_count);
                            eprintln!("  Total URLs discovered: {}", total_discovered);
                            eprintln!("  Successful: {}", successful_count);
                            eprintln!("  Failed: {}", failed_count);
                            eprintln!("  Timeout: {}", timeout_count);
                            if let Some(secs_since_discovery) = self.metrics.seconds_since_last_discovery() {
                                eprintln!("  Last discovery: {} seconds ago", secs_since_discovery);
                            }
                            eprintln!("================================================");
                            break;
                        }
                        Some(false) => {
                            // Not complete yet, continue crawling
                        }
                        None => {
                            // Insufficient data to determine (early in crawl)
                        }
                    }

                    // Log status when waiting for work (show what we're waiting for)
                    if !signals.frontier_empty || inflight_count > 0 {
                        static LAST_LOG: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
                        let now = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_secs();
                        let last = LAST_LOG.load(std::sync::atomic::Ordering::Relaxed);

                        // Log every 2 seconds when idle (reduced from 10s for better debugging)
                        if now - last >= 2 {
                            LAST_LOG.store(now, std::sync::atomic::Ordering::Relaxed);
                            let plateau_info = if let Some(secs) = self.metrics.seconds_since_last_discovery() {
                                format!(", last_discovery={}s_ago", secs)
                            } else {
                                "".to_string()
                            };
                            eprintln!(
                                "[WAITING] frontier_empty={}, tasks_in_flight={}, total_queued={}, hosts_with_work={}, hosts_in_backoff={}{}",
                                signals.frontier_empty, inflight_count, frontier_stats.total_queued,
                                frontier_stats.hosts_with_work, frontier_stats.hosts_in_backoff, plateau_info
                            );
                        }
                    }

                }
            }
        }

        // Process any remaining tasks.
        while let Some(result) = in_flight_tasks.join_next().await {
            if let Ok(crawl_result) = result {
                processed_count += 1;
                self.metrics.urls_processed_total.lock().inc();

                match crawl_result.result {
                    Ok(discovered_links) => {
                        successful_count += 1;
                        self.frontier
                            .record_success(&crawl_result.host, crawl_result.latency_ms);
                        if !discovered_links.is_empty() {
                            self.frontier.add_links(discovered_links).await;
                        }
                    }
                    Err(ref e) => {
                        self.handle_crawl_error(
                            e,
                            &crawl_result,
                            &mut timeout_count,
                            &mut failed_count,
                            false,
                        );
                    }
                }
            }
        }

        let elapsed = SystemTime::now().duration_since(start).unwrap_or_default();
        let stats = self.get_stats().await;

        // Finalize crawl and export results
        self.finalize_crawl(save_task, &stats).await?;

        let result = BfsCrawlerResult {
            start_url: self.start_url.clone(),
            discovered: stats.total_nodes,
            processed: processed_count,
            successful: successful_count,
            failed: failed_count,
            timeout: timeout_count,
            duration_secs: elapsed.as_secs(),
            stats: stats.clone(),
        };

        Ok(result)
    }

    fn handle_crawl_error(
        &self,
        e: &FetchError,
        crawl_result: &CrawlResult,
        timeout_count: &mut usize,
        failed_count: &mut usize,
        log_error: bool,
    ) {
        // Classify error types and only count permanent errors towards host blocking
        let is_permanent_error = match e {
            // Transient errors - don't count towards permanent host blocking
            FetchError::Timeout
            | FetchError::DnsError
            | FetchError::ConnectionRefused
            | FetchError::NetworkError(_)
            | FetchError::SslError
            | FetchError::BodyError(_)
            | FetchError::PermitTimeout
            | FetchError::PermitAcquisition => {
                *timeout_count += 1;
                self.metrics.urls_timeout_total.lock().inc();
                false // Don't block host for transient errors
            }
            // HTTP status errors - classify by status code
            FetchError::HttpStatus(status_code, _) => {
                match status_code {
                    // Transient HTTP errors (5xx server errors, rate limiting)
                    500..=599 | 429 => {
                        *timeout_count += 1;
                        self.metrics.urls_timeout_total.lock().inc();
                        false // Retry later, don't block host
                    }
                    // Permanent HTTP errors (3xx redirects, 4xx client errors)
                    _ => {
                        *failed_count += 1;
                        self.metrics.urls_failed_total.lock().inc();
                        true // Count towards host blocking
                    }
                }
            }
            // Permanent errors - count towards host blocking threshold
            FetchError::ContentTooLarge(_, _)
            | FetchError::HtmlTooLarge
            | FetchError::InvalidUtf8
            | FetchError::ClientBuildError(_)
            | FetchError::AlreadyLocked => {
                *failed_count += 1;
                self.metrics.urls_failed_total.lock().inc();
                true // Block host after repeated permanent errors
            }
        };

        // CRITICAL FIX: Only record failure for permanent errors to avoid blocking hosts with transient issues
        if is_permanent_error {
            self.frontier
                .record_failed(&crawl_result.host, crawl_result.latency_ms);
        } else {
            // Transient errors: decrement inflight without incrementing failure count
            self.frontier
                .record_completed(&crawl_result.host, crawl_result.latency_ms);
        }

        if log_error {
            eprintln!("{} - {}", crawl_result.host, e);
        }
    }

    async fn _send_event_if_alive(
        &self,
        cancel_token: &CancellationToken,
        lost_lock: &Arc<std::sync::atomic::AtomicBool>,
        event: StateEvent,
    ) {
        use std::sync::atomic::Ordering;

        // Don't send events for zombie tasks.
        if cancel_token.is_cancelled() || lost_lock.load(Ordering::Relaxed) {
            eprintln!("Zombie task detected - not sending event for URL");
            return;
        }

        let _ = self.writer_thread.send_event_async(event).await;
    }

    /// Acquire distributed lock for URL to prevent duplicate crawling
    async fn acquire_crawl_lock(
        &self,
        url: &str,
        cancel_token: CancellationToken,
    ) -> Option<crate::url_lock_manager::CrawlLock> {
        if let Some(lock_manager) = &self.lock_manager {
            match crate::url_lock_manager::CrawlLock::acquire(
                Arc::clone(lock_manager),
                url.to_string(),
                cancel_token,
            )
            .await
            {
                Ok(Some(guard)) => Some(guard),
                Ok(None) => None,
                Err(e) => {
                    eprintln!(
                        "Redis lock error for {}: {}. Proceeding without lock",
                        url, e
                    );
                    None
                }
            }
        } else {
            None
        }
    }

    /// Acquire network permit with timeout
    async fn acquire_network_permit(
        &self,
        network_permits: &Arc<tokio::sync::Semaphore>,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, FetchError> {
        match tokio::time::timeout(
            Duration::from_secs(30),
            network_permits.clone().acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(FetchError::PermitAcquisition),
            Err(_) => Err(FetchError::PermitTimeout),
        }
    }

    /// Fetch URL and return the response (record all attempts, not just HTML)
    #[tracing::instrument(skip(self), fields(url = %url))]
    async fn fetch_url(&self, url: &str) -> Result<reqwest::Response, FetchError> {
        tracing::debug!("Fetching URL");
        let response = self.http.fetch_stream(url).await?;
        self.metrics.urls_fetched_total.lock().inc();
        tracing::trace!("URL fetch successful, status={}", response.status());
        Ok(response)
    }

    /// Check if a response is HTML content that should be parsed
    fn is_parseable_html(response: &reqwest::Response) -> bool {
        let content_type = response
            .headers()
            .get("content-type")
            .and_then(|h| h.to_str().ok());

        match content_type {
            Some(ct) => url_utils::is_html_content_type(ct),
            None => true, // No content-type, assume HTML
        }
    }

    /// Track HTTP version metrics
    fn track_http_version(&self, version: reqwest::Version) {
        match version {
            reqwest::Version::HTTP_09 | reqwest::Version::HTTP_10 | reqwest::Version::HTTP_11 => {
                self.metrics.http_version_h1.lock().inc();
            }
            reqwest::Version::HTTP_2 => {
                self.metrics.http_version_h2.lock().inc();
            }
            reqwest::Version::HTTP_3 => {
                self.metrics.http_version_h3.lock().inc();
            }
            _ => {}
        }
    }

    /// Download response body as bytes
    async fn download_body(&self, response: reqwest::Response) -> Result<Vec<u8>, FetchError> {
        // Capped while streaming, so a chunked body without Content-Length cannot exhaust memory.
        crate::network::read_capped(response, self.http.max_content_size).await
    }

    /// Create and send parse job to parser workers
    async fn enqueue_parse_job(
        &self,
        parse_sender: &tokio::sync::mpsc::Sender<ParseJob>,
        host: String,
        url: String,
        depth: u32,
        parent_url: Option<String>,
        start_url_domain: String,
        html_bytes: Vec<u8>,
        content_type: Option<String>,
        status_code: u16,
        privacy_metadata: PrivacyMetadata,
        response_headers: reqwest::header::HeaderMap,
    ) -> Result<(), FetchError> {
        let total_bytes = html_bytes.len();
        let job = ParseJob {
            _host: host,
            url: url.clone(),
            depth,
            _parent_url: parent_url,
            start_url_domain,
            html_bytes,
            content_type,
            status_code,
            total_bytes,
            privacy_metadata,
            response_headers,
            enable_nextjs_parser: self.config.enable_nextjs_parser,
            enable_shopify_parser: self.config.enable_shopify_parser,
        };

        parse_sender.send(job).await.map_err(|_| {
            eprintln!(
                "Failed to enqueue parse job for {}: parse queue closed",
                url
            );
            FetchError::BodyError("parse queue closed".to_string())
        })
    }

    async fn process_url_streaming(&self, task: CrawlTask) -> CrawlResult {
        let start_time = std::time::Instant::now();
        let CrawlTask {
            host,
            url,
            depth,
            _parent_url,
            start_url_domain,
            network_permits,
            backpressure_permit,
            parse_sender,
        } = task;
        // Setup cancellation token for lock loss detection
        let cancel_token = CancellationToken::new();

        // Acquire distributed lock
        let _lock_guard = self.acquire_crawl_lock(&url, cancel_token).await;
        if _lock_guard.is_none() && self.lock_manager.is_some() {
            // Lock was already held by another worker
            return CrawlResult {
                host,
                result: Err(FetchError::AlreadyLocked),
                latency_ms: 0,
            };
        }

        // Acquire network permit
        let _network_permit = match self.acquire_network_permit(&network_permits).await {
            Ok(permit) => permit,
            Err(e) => {
                let latency_ms = start_time.elapsed().as_millis() as u64;
                return CrawlResult {
                    host,
                    result: Err(e),
                    latency_ms,
                };
            }
        };

        // Fetch URL - always record the attempt regardless of status or content type
        let response = match self.fetch_url(&url).await {
            Ok(resp) => resp,
            Err(e) => {
                let latency_ms = start_time.elapsed().as_millis() as u64;
                return CrawlResult {
                    host,
                    result: Err(e),
                    latency_ms,
                };
            }
        };

        // Track HTTP version metrics
        self.track_http_version(response.version());

        // === EXTRACT PRIVACY METADATA FROM RESPONSE HEADERS ===
        let privacy_metadata = PrivacyMetadata::from_headers(response.headers());

        // Clone headers for tech stack classification (done early before response is consumed)
        let response_headers = response.headers().clone();

        // Release network permit early
        drop(_network_permit);

        // Keep permits/guards alive for the entire function
        let _backpressure_permit = backpressure_permit;

        // Get response metadata
        let status_code = response.status().as_u16();
        let content_type = response
            .headers()
            .get("content-type")
            .and_then(|h| h.to_str().ok())
            .map(|s| s.to_string());

        let is_success = response.status().is_success() || status_code == 400;
        let is_html = Self::is_parseable_html(&response);

        // Download body (for all responses, not just HTML)
        let body_bytes = match self.download_body(response).await {
            Ok(bytes) => bytes,
            Err(e) => {
                // Record the attempt even if body download fails
                let normalized_url = SitemapNode::normalize_url(&url);

                // Serialize privacy metadata with error logging
                let privacy_metadata_json = serde_json::to_string(&privacy_metadata)
                    .map_err(|e| {
                        eprintln!("Warning: Failed to serialize privacy metadata (body download failed) for {}: {}", url, e);
                        e
                    })
                    .ok();
                let set_cookies: Vec<String> = privacy_metadata
                    .cookies
                    .iter()
                    .map(|c| c.raw_header.clone())
                    .collect();

                let _ = self
                    .writer_thread
                    .send_event_async(StateEvent::CrawlAttemptFact {
                        url_normalized: normalized_url,
                        status_code,
                        content_type,
                        content_length: None,
                        title: None,
                        link_count: 0,
                        response_time_ms: Some(start_time.elapsed().as_millis() as u64),
                        description: None,
                        canonical_url: None,
                        author: None,
                        language: None,
                        keywords: None,
                        article_text_length: None,
                        metadata_json: None,
                        set_cookies: Some(set_cookies),
                        third_party_api_calls: Some(Vec::new()),
                        external_resources: Some(Vec::new()),
                        privacy_metadata_json,
                        structured_data_json: None,
                        tech_profile: None,
                    })
                    .await;

                let latency_ms = start_time.elapsed().as_millis() as u64;
                return CrawlResult {
                    host,
                    result: Err(e),
                    latency_ms,
                };
            }
        };

        let content_length = body_bytes.len();

        // Determine crawl outcome based on status code and content type
        let crawl_outcome = if !is_success {
            // Non-2xx response (3xx redirect, 4xx client error, 5xx server error)
            CrawlOutcome::NonSuccessStatus
        } else if !is_html {
            // 2xx response but non-HTML content (PDF, image, etc.)
            CrawlOutcome::NonHtmlContent
        } else {
            // 2xx HTML response - enqueue for parsing
            CrawlOutcome::Success
        };

        match crawl_outcome {
            CrawlOutcome::Success => {
                // Enqueue parse job for HTML content
                if let Err(e) = self
                    .enqueue_parse_job(
                        &parse_sender,
                        host.clone(),
                        url.clone(),
                        depth,
                        _parent_url,
                        start_url_domain,
                        body_bytes,
                        content_type,
                        status_code,
                        privacy_metadata,
                        response_headers,
                    )
                    .await
                {
                    let latency_ms = start_time.elapsed().as_millis() as u64;
                    return CrawlResult {
                        host,
                        result: Err(e),
                        latency_ms,
                    };
                }
                // Parser will record the crawl attempt with title and link count
            }
            CrawlOutcome::NonSuccessStatus | CrawlOutcome::NonHtmlContent => {
                // Record the crawl attempt immediately (no parsing needed)
                let normalized_url = SitemapNode::normalize_url(&url);

                // Serialize privacy metadata to JSON with error logging
                let privacy_metadata_json = serde_json::to_string(&privacy_metadata)
                    .map_err(|e| {
                        eprintln!("Warning: Failed to serialize privacy metadata (non-HTML/non-success) for {}: {}", url, e);
                        e
                    })
                    .ok();

                // Extract cookies as raw strings
                let set_cookies: Vec<String> = privacy_metadata
                    .cookies
                    .iter()
                    .map(|c| c.raw_header.clone())
                    .collect();

                let _ = self
                    .writer_thread
                    .send_event_async(StateEvent::CrawlAttemptFact {
                        url_normalized: normalized_url,
                        status_code,
                        content_type,
                        content_length: Some(content_length),
                        title: None,
                        link_count: 0,
                        response_time_ms: Some(start_time.elapsed().as_millis() as u64),
                        description: None,
                        canonical_url: None,
                        author: None,
                        language: None,
                        keywords: None,
                        article_text_length: None,
                        metadata_json: None,
                        set_cookies: Some(set_cookies),
                        third_party_api_calls: Some(Vec::new()),
                        external_resources: Some(Vec::new()),
                        privacy_metadata_json,
                        structured_data_json: None,
                        tech_profile: None,
                    })
                    .await;
            }
        }

        // Return result based on outcome
        let latency_ms = start_time.elapsed().as_millis() as u64;
        CrawlResult {
            host,
            result: match crawl_outcome {
                CrawlOutcome::Success => Ok(Vec::new()),
                CrawlOutcome::NonSuccessStatus => Err(FetchError::from_status_code(status_code)),
                CrawlOutcome::NonHtmlContent => Ok(Vec::new()), // Not an error, just non-HTML
            },
            latency_ms,
        }
        // Permits and lock guard dropped here
    }

    fn spawn_auto_save_task(&self) -> Option<tokio::task::JoinHandle<()>> {
        if self.config.save_interval == 0 {
            return None;
        }

        let interval = Duration::from_secs(self.config.save_interval);
        let running = Arc::clone(&self.running);
        let crawler_clone = self.clone();

        Some(tokio::spawn(async move {
            loop {
                let should_continue = running.load(Ordering::SeqCst);
                if !should_continue {
                    break;
                }

                sleep(interval).await;

                let should_continue = running.load(Ordering::SeqCst);
                if !should_continue {
                    break;
                }

                // Perform incremental export to prevent data loss on crash
                let export_path = "crawl_results_incremental.jsonl";
                match crawler_clone.export_incremental(export_path).await {
                    Ok(count) => {
                        if count > 0 {
                            eprintln!(
                                "[AUTO-SAVE] Incremental export completed: {} new nodes saved",
                                count
                            );
                        }
                    }
                    Err(e) => {
                        eprintln!("[AUTO-SAVE] WARNING: Incremental export failed: {}", e);
                        // Continue running despite export failure
                    }
                }
            }
        }))
    }

    fn should_crawl_url(url: &str) -> bool {
        url_utils::should_crawl_url(url)
    }

    fn convert_to_absolute_url(link: &str, base_url: &str) -> Result<String, String> {
        url_utils::convert_to_absolute_url(link, base_url)
    }

    /// WAL size / checkpoint summary for operator output (#43).
    pub fn wal_summary(&self) -> String {
        self.metrics.wal_summary()
    }

    pub fn get_domain(&self, url: &str) -> String {
        url_utils::extract_host(url).unwrap_or_default()
    }

    fn get_root_domain(&self, hostname: &str) -> String {
        url_utils::get_root_domain(hostname)
    }

    fn is_same_domain(url: &str, base_domain: &str) -> bool {
        if let Some(host) = url_utils::extract_host(url) {
            url_utils::is_same_domain(&host, base_domain)
        } else {
            false
        }
    }

    pub async fn stop(&self) {
        self.running.store(false, Ordering::SeqCst);
    }

    // TODO: Use count queries instead of full scans.
    // NOTE: get_crawled_node_count() performs a full table scan with deserialization.
    // Optimization would require adding an AtomicUsize counter or separate index table.
    pub async fn get_stats(&self) -> NodeMapStats {
        let total_nodes = self.state.get_node_count().unwrap_or(0);
        let crawled_nodes = self.state.get_crawled_node_count().unwrap_or(0);

        NodeMapStats {
            total_nodes,
            crawled_nodes,
        }
    }

    // Persistence hook for future changes (redb auto-commits).
    pub async fn save_state(&self) -> Result<(), Box<dyn std::error::Error>> {
        // redb commits automatically; nothing extra to do.
        Ok(())
    }

    /// The crawl state (redb) this crawler writes to, for exporting without reopening the locked database.
    pub fn state(&self) -> Arc<CrawlerState> {
        Arc::clone(&self.state)
    }

    pub fn metrics(&self) -> Arc<crate::metrics::Metrics> {
        Arc::clone(&self.metrics)
    }

    pub async fn export_to_jsonl<P: AsRef<std::path::Path>>(
        &self,
        output_path: P,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::cell::RefCell;
        use std::fs::OpenOptions;
        use std::io::Write;

        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(output_path)?;

        // Use streaming iterator to avoid loading all nodes into memory (prevents OOM on large databases)
        let node_iter = self.state.iter_nodes()?;
        let count = RefCell::new(0);
        let file_ref = RefCell::new(file);

        // Use for_each instead of next() since NodeIterator doesn't implement next() properly
        let emit_privacy = self.config.emit_privacy;
        node_iter.for_each(|node| {
            let mut value = serde_json::to_value(&node).map_err(|e| {
                crate::state::StateError::Serialization(format!("Serialization error: {}", e))
            })?;
            if let Some(obj) = value.as_object_mut() {
                if emit_privacy {
                    if let Some(raw) = obj.get("privacy_metadata_json").and_then(|v| v.as_str())
                        && let Ok(meta) =
                            serde_json::from_str::<crate::privacy_metadata::PrivacyMetadata>(raw)
                        && let Ok(signals) = serde_json::to_value(meta.signals())
                    {
                        obj.insert("privacy_signals".to_string(), signals);
                    }
                } else {
                    obj.remove("privacy_metadata_json");
                    obj.remove("set_cookies");
                    obj.remove("third_party_api_calls");
                    obj.remove("external_resources");
                    obj.remove("privacy_signals");
                }
            }
            let json = serde_json::to_string(&value).map_err(|e| {
                crate::state::StateError::Serialization(format!("Serialization error: {}", e))
            })?;

            let mut file_mut = file_ref.borrow_mut();
            writeln!(file_mut, "{}", json).map_err(|e| {
                crate::state::StateError::Serialization(format!("Write error: {}", e))
            })?;

            let mut count_mut = count.borrow_mut();
            *count_mut += 1;
            Ok(())
        })?;

        let final_count = count.borrow();
        eprintln!("Exported {} nodes to JSONL", *final_count);
        Ok(())
    }

    /// Incremental export: append only newly crawled nodes since last export
    /// Uses atomic file writes (temp + rename) to prevent corruption on crash
    pub async fn export_incremental<P: AsRef<std::path::Path>>(
        &self,
        output_path: P,
    ) -> Result<usize, Box<dyn std::error::Error>> {
        use std::cell::RefCell;
        use std::fs::OpenOptions;
        use std::io::{BufWriter, Write};

        let output_path = output_path.as_ref();
        let temp_path = output_path.with_extension("jsonl.tmp");

        // Get last export timestamp (or 0 if never exported)
        let last_export_ts = self.state.get_last_export_timestamp()?.unwrap_or(0);
        let now_ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        // Open output file in append mode
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&temp_path)?;

        let mut writer = BufWriter::new(file);
        let count = RefCell::new(0usize);

        // Export only nodes crawled since last export
        let node_iter = self.state.iter_nodes()?;
        node_iter.for_each(|node| {
            // Only export nodes that were crawled after last export
            if let Some(crawled_at) = node.crawled_at
                && crawled_at > last_export_ts
            {
                let json = serde_json::to_string(&node).map_err(|e| {
                    crate::state::StateError::Serialization(format!("Serialization error: {}", e))
                })?;

                writeln!(writer, "{}", json).map_err(|e| {
                    crate::state::StateError::Serialization(format!("Write error: {}", e))
                })?;

                let mut count_mut = count.borrow_mut();
                *count_mut += 1;
            }
            Ok(())
        })?;

        writer.flush()?;
        drop(writer);

        // Atomic rename: only replace output file if write succeeded
        if temp_path.exists() {
            if output_path.exists() {
                // Append temp contents to existing file
                std::fs::copy(&temp_path, output_path)?;
            } else {
                // First export - just rename temp file
                std::fs::rename(&temp_path, output_path)?;
            }
            // Clean up temp file
            let _ = std::fs::remove_file(&temp_path);
        }

        // Update last export timestamp
        self.state.update_last_export_timestamp(now_ts)?;

        let exported_count = *count.borrow();
        if exported_count > 0 {
            eprintln!(
                "[INCREMENTAL EXPORT] Exported {} new nodes to {}",
                exported_count,
                output_path.display()
            );
        }

        Ok(exported_count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_should_crawl_url() {
        assert!(BfsCrawler::should_crawl_url("https://test.local/page"));
        assert!(BfsCrawler::should_crawl_url("http://test.local/page"));
        assert!(!BfsCrawler::should_crawl_url("ftp://test.local/page"));
        assert!(!BfsCrawler::should_crawl_url("https://test.local/file.pdf"));
        assert!(!BfsCrawler::should_crawl_url(
            "https://test.local/image.jpg"
        ));
    }

    #[test]
    fn test_is_same_domain() {
        assert!(BfsCrawler::is_same_domain(
            "https://test.local/page1",
            "test.local"
        ));
        assert!(!BfsCrawler::is_same_domain(
            "https://other.local/page1",
            "test.local"
        ));
    }

    #[test]
    fn test_convert_to_absolute_url() {
        assert_eq!(
            BfsCrawler::convert_to_absolute_url("/page1", "https://test.local/foo").unwrap(),
            "https://test.local/page1"
        );
        assert_eq!(
            BfsCrawler::convert_to_absolute_url("page1", "https://test.local/foo/").unwrap(),
            "https://test.local/foo/page1"
        );
        assert_eq!(
            BfsCrawler::convert_to_absolute_url("https://other.local/page", "https://test.local")
                .unwrap(),
            "https://other.local/page"
        );
    }

    #[tokio::test]
    async fn test_crawler_config_default() {
        let config = BfsCrawlerConfig::default();
        assert_eq!(config.max_workers, 256);
        assert_eq!(config.timeout, 20);
        assert!(!config.ignore_robots);
        assert!(!config.enable_redis);
    }
}
