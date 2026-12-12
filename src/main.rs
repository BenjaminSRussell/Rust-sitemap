// Style lints allowed deliberately: signatures/error enums are part of the public API (breaking them is a
// refactor of its own); everything else is `-D warnings` clean.
#![allow(
    clippy::too_many_arguments,
    clippy::result_large_err,
    clippy::type_complexity,
    clippy::enum_variant_names
)]
use rustmapper::{
    bfs_crawler, frontier, metrics, network, seeder, state, tech_classifier, url_lock_manager,
    url_utils, wal, work_stealing, writer_thread,
};

mod cli;
mod logging;
mod metrics_server;
mod orchestration;
#[cfg(test)]
mod redis_test_support;
mod sitemap_writer;

use bfs_crawler::BfsCrawler;
use cli::{Cli, Commands};
use orchestration::{
    apply_preset, build_crawler, build_crawler_config, run_export_sitemap_command,
    setup_shutdown_handler, spawn_shard_workers,
};
use state::CrawlerState;
use thiserror::Error;
use url_utils::normalize_url_for_cli;

#[derive(Error, Debug)]
pub enum MainError {
    #[error("Crawler error: {0}")]
    Crawler(String),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("State error: {0}")]
    State(String),

    #[error("Export error: {0}")]
    Export(String),
}

impl From<Box<dyn std::error::Error>> for MainError {
    fn from(err: Box<dyn std::error::Error>) -> Self {
        // Check if it's an IO error to preserve type
        if let Some(io_err) = err.downcast_ref::<std::io::Error>() {
            MainError::Io(std::io::Error::new(io_err.kind(), io_err.to_string()))
        } else {
            MainError::Crawler(err.to_string())
        }
    }
}

// [Zencoder Task Doc]
// WHAT: Signals worker shutdown, exports crawl results to JSONL, and prints final statistics.
// USED_BY: src/main.rs (Crawl and Resume command handlers)

/// Start the optional Prometheus/report endpoint (#34). Bind failures are reported, not fatal.
async fn start_metrics_server(
    addr: Option<&str>,
    crawler: &BfsCrawler,
    start_url: &str,
    data_dir: &str,
) {
    let Some(addr) = addr else { return };
    let ctx = metrics_server::ReportContext {
        start_url: start_url.to_string(),
        data_dir: data_dir.to_string(),
    };
    match metrics_server::spawn(addr, crawler.metrics(), ctx).await {
        Ok(bound) => println!(
            "Metrics: http://{bound}/metrics (Prometheus), live report: http://{bound}/report"
        ),
        Err(e) => eprintln!("Warning: could not start metrics server on {addr}: {e}"),
    }
}

/// Shuts down workers, exports results, and prints stats.
#[tracing::instrument(skip(crawler, result, governor_shutdown, shard_shutdown), fields(command = %command_type))]
async fn finish_crawl(
    crawler: BfsCrawler,
    result: bfs_crawler::BfsCrawlerResult,
    export_data_dir: &str,
    data_dir: &str,
    governor_shutdown: tokio::sync::watch::Sender<bool>,
    shard_shutdown: tokio::sync::watch::Sender<bool>,
    command_type: &str,
    html_report: Option<String>,
) -> Result<(), MainError> {
    tracing::debug!("Beginning post-crawl cleanup");

    tracing::debug!("Sending shutdown signals to governor and shards");
    let _ = governor_shutdown.send(true);
    let _ = shard_shutdown.send(true);

    // Export to JSONL
    let jsonl_path = std::path::Path::new(export_data_dir).join("sitemap.jsonl");
    tracing::info!("Exporting results to JSONL: {}", jsonl_path.display());
    crawler.export_to_jsonl(&jsonl_path).await?;
    println!("Exported JSONL to: {}", jsonl_path.display());

    // Export to XML sitemap
    let xml_path = std::path::Path::new(export_data_dir).join("sitemap.xml");
    tracing::info!("Exporting results to XML: {}", xml_path.display());
    match orchestration::export::export_sitemap_from_state(
        &crawler.state(),
        xml_path.to_str().unwrap_or("sitemap.xml").to_string(),
        true, // include_lastmod
        true, // include_changefreq
        0.5,  // default_priority
        None, // max_urls_per_sitemap (default 50k)
    ) {
        Ok(()) => {
            println!("Exported XML to: {}", xml_path.display());
        }
        Err(e) => {
            eprintln!("Warning: Failed to export XML sitemap: {}", e);
        }
    }

    if let Some(report_path) = html_report {
        match crawler
            .metrics()
            .write_html_report(&report_path, &result.start_url, data_dir)
        {
            Ok(()) => println!("Wrote HTML crawl report to: {}", report_path),
            Err(e) => eprintln!("Warning: Failed to write HTML report: {}", e),
        }
    }

    let success_rate = if result.processed > 0 {
        result.successful as f64 / result.processed as f64 * 100.0
    } else {
        0.0
    };
    println!(
        "{} complete: discovered {}, processed {} ({} success, {} failed, {} timeout, {:.1}% success rate), {}s, data: {}",
        command_type,
        result.discovered,
        result.processed,
        result.successful,
        result.failed,
        result.timeout,
        success_rate,
        result.duration_secs,
        data_dir
    );

    Ok(())
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), MainError> {
    let cli = Cli::parse_args();

    // Set up logging early - writes to <data_dir>/logs/
    let data_dir_for_logging = match &cli.command {
        Commands::Crawl { data_dir, .. } => data_dir,
        Commands::Resume { data_dir, .. } => data_dir,
        Commands::ExportSitemap { data_dir, .. } => data_dir,
        Commands::Wipe { data_dir } => data_dir,
        Commands::Classify { data_dir, .. } => data_dir,
    };

    if let Err(e) = logging::init_logging_in_data_dir(data_dir_for_logging) {
        eprintln!("Warning: Failed to initialize logging: {}", e);
        eprintln!("Continuing without file logging...");
    }

    tracing::info!("Starting rust_sitemap");

    match cli.command {
        Commands::Crawl {
            start_url,
            data_dir,
            preset,
            mut workers,
            user_agent,
            mut timeout,
            mut ignore_robots,
            seeding_strategy,
            seeder_timeout,
            enable_redis,
            redis_url,
            lock_ttl,
            save_interval,
            mut max_urls,
            duration,
            no_emit_privacy,
            enable_nextjs_parser,
            enable_shopify_parser,
            wal_checkpoint_every,
            wal_max_bytes,
            html_report,
            metrics_addr,
            idle_plateau_secs,
            idle_grace_secs,
        } => {
            if let Some(preset_name) = &preset {
                tracing::info!("Applying preset configuration: {}", preset_name);
                apply_preset(
                    preset_name,
                    &mut workers,
                    &mut timeout,
                    &mut ignore_robots,
                    &mut max_urls,
                );
            }

            let normalized_start_url = normalize_url_for_cli(&start_url);

            if enable_redis {
                tracing::info!(
                    "Starting crawl: url={}, workers={}, timeout={}s, mode=distributed",
                    normalized_start_url,
                    workers,
                    timeout
                );
                tracing::debug!(
                    "Redis configuration: url={}, lock_ttl={}s",
                    redis_url,
                    lock_ttl
                );
                println!(
                    "Crawling {} ({} concurrent requests, {}s timeout, Redis distributed mode)",
                    normalized_start_url, workers, timeout
                );
                println!("Redis URL: {}, Lock TTL: {}s", redis_url, lock_ttl);
            } else {
                tracing::info!(
                    "Starting crawl: url={}, workers={}, timeout={}s, mode=standalone",
                    normalized_start_url,
                    workers,
                    timeout
                );
                println!(
                    "Crawling {} ({} concurrent requests, {}s timeout)",
                    normalized_start_url, workers, timeout
                );
            }

            let mut config = build_crawler_config(
                workers,
                timeout,
                user_agent,
                ignore_robots,
                enable_redis,
                redis_url,
                lock_ttl,
                save_interval,
                max_urls,
                duration,
                !no_emit_privacy,
                enable_nextjs_parser,
                enable_shopify_parser,
            );
            config.wal_checkpoint_every = wal_checkpoint_every;
            config.wal_max_bytes = wal_max_bytes;
            config.idle_plateau_secs = idle_plateau_secs;
            config.idle_grace_secs = idle_grace_secs;

            tracing::debug!("Building crawler configuration");
            let (mut crawler, frontier_shards, _work_tx, governor_shutdown, shard_shutdown) =
                build_crawler(normalized_start_url.clone(), &data_dir, config).await?;

            start_metrics_server(
                metrics_addr.as_deref(),
                &crawler,
                &normalized_start_url,
                &data_dir,
            )
            .await;

            tracing::debug!("Setting up shutdown handler");
            let _shutdown_tx = setup_shutdown_handler(
                crawler.clone(),
                data_dir.clone(),
                governor_shutdown.clone(),
                shard_shutdown.clone(),
            );

            let crawler_for_export = crawler.clone();
            let export_data_dir = data_dir.clone();

            tracing::info!(
                "Initializing crawler with seeding strategy: {}",
                seeding_strategy
            );
            crawler.set_seeder_timeout(std::time::Duration::from_secs(seeder_timeout));
            crawler.initialize(&seeding_strategy).await?;

            let start_url_domain = crawler.get_domain(&normalized_start_url);
            tracing::debug!(
                "Spawning {} shard workers for domain: {}",
                frontier_shards.len(),
                start_url_domain
            );
            spawn_shard_workers(frontier_shards, start_url_domain);

            tracing::info!("Starting crawl");
            let result = crawler.start_crawling().await?;
            tracing::info!(
                "Crawl completed: discovered={}, processed={}, successful={}",
                result.discovered,
                result.processed,
                result.successful
            );
            println!("{}", crawler.wal_summary());

            finish_crawl(
                crawler_for_export,
                result,
                &export_data_dir,
                &data_dir,
                governor_shutdown,
                shard_shutdown,
                "Crawl",
                html_report,
            )
            .await?;
        }

        Commands::Resume {
            data_dir,
            workers,
            user_agent,
            timeout,
            ignore_robots,
            enable_redis,
            redis_url,
            lock_ttl,
            max_urls,
            duration,
            metrics_addr,
            idle_plateau_secs,
            idle_grace_secs,
        } => {
            tracing::info!(
                "Resuming crawl from data_dir={}, workers={}, timeout={}s",
                data_dir,
                workers,
                timeout
            );
            println!(
                "Resuming crawl from {} ({} concurrent requests, {}s timeout)",
                data_dir, workers, timeout
            );

            // Load state to recover start URL from last crawl.
            let state =
                CrawlerState::new(&data_dir).map_err(|e| MainError::State(e.to_string()))?;

            // Placeholder URL for construction - saved frontier drives the actual work.
            let mut placeholder_start_url = "https://example.com".to_string();
            if let Ok(node_iter) = state.iter_nodes() {
                let mut found = None;
                let _ = node_iter.for_each(|node| {
                    if found.is_none() {
                        found = Some(node.url.clone());
                    }
                    Ok(())
                });
                if let Some(url) = found {
                    placeholder_start_url = url;
                }
            }
            // redb holds an exclusive file lock; release it before build_crawler
            // reopens the database, otherwise resume always failed with
            // "Database already open" (#30).
            drop(state);

            let mut config = build_crawler_config(
                workers,
                timeout,
                user_agent,
                ignore_robots,
                enable_redis,
                redis_url,
                lock_ttl,
                300, // Save interval: 5 minutes
                max_urls,
                duration,
                true,
                false,
                false,
            );
            config.idle_plateau_secs = idle_plateau_secs;
            config.idle_grace_secs = idle_grace_secs;
            // Rebuild queued-but-unfetched URLs and skip already-crawled ones (#30).
            config.restore_frontier = true;

            let (mut crawler, frontier_shards, _work_tx, governor_shutdown, shard_shutdown) =
                build_crawler(placeholder_start_url.clone(), &data_dir, config).await?;

            start_metrics_server(
                metrics_addr.as_deref(),
                &crawler,
                &placeholder_start_url,
                &data_dir,
            )
            .await;

            let _shutdown_tx = setup_shutdown_handler(
                crawler.clone(),
                data_dir.clone(),
                governor_shutdown.clone(),
                shard_shutdown.clone(),
            );

            let crawler_for_export = crawler.clone();
            let export_data_dir = data_dir.clone();

            let start_url_domain = crawler.get_domain(&placeholder_start_url);
            spawn_shard_workers(frontier_shards, start_url_domain);

            crawler.initialize("none").await?;

            let result = crawler.start_crawling().await?;

            finish_crawl(
                crawler_for_export,
                result,
                &export_data_dir,
                &data_dir,
                governor_shutdown,
                shard_shutdown,
                "Resume",
                None,
            )
            .await?;
        }

        Commands::ExportSitemap {
            data_dir,
            output,
            include_lastmod,
            include_changefreq,
            default_priority,
            max_urls_per_sitemap,
        } => {
            tracing::info!(
                "Exporting sitemap from data_dir={} to output={}",
                data_dir,
                output
            );
            run_export_sitemap_command(
                data_dir,
                output,
                include_lastmod,
                include_changefreq,
                default_priority,
                Some(max_urls_per_sitemap),
            )
            .await?;
        }

        Commands::Classify {
            data_dir,
            input,
            out,
            shopify_only,
        } => {
            let jsonl = input.unwrap_or_else(|| {
                std::path::Path::new(&data_dir)
                    .join("sitemap.jsonl")
                    .to_string_lossy()
                    .into_owned()
            });
            let path = std::path::Path::new(&jsonl);
            if !path.exists() {
                eprintln!("warning: no JSONL at {} — empty report", path.display());
                let report = tech_classifier::TechReport::default();
                let body = serde_json::to_string_pretty(&report)
                    .map_err(|e| MainError::Export(e.to_string()))?;
                std::fs::write(&out, body)?;
                println!("Wrote empty tech report to {}", out);
            } else {
                let report = tech_classifier::report_from_jsonl_path(path, shopify_only)?;
                if report.total_rows == 0 {
                    eprintln!("warning: JSONL had no usable rows");
                }
                let body = serde_json::to_string_pretty(&report)
                    .map_err(|e| MainError::Export(e.to_string()))?;
                std::fs::write(&out, body)?;
                println!(
                    "Tech report: {} rows ({} classified, {} unknown) → {}",
                    report.total_rows, report.classified, report.unknown, out
                );
                for (tech, count) in &report.counts {
                    println!("  {:>4}  {}", count, tech);
                }
            }
        }
        Commands::Wipe { data_dir } => {
            tracing::warn!("Wiping all crawl data from: {}", data_dir);
            println!("Wiping all crawl data from: {}", data_dir);

            if std::path::Path::new(&data_dir).exists() {
                std::fs::remove_dir_all(&data_dir).map_err(MainError::Io)?;
                tracing::info!("Successfully wiped data directory: {}", data_dir);
                println!("Successfully wiped: {}", data_dir);
            } else {
                tracing::warn!("Directory does not exist: {}", data_dir);
                println!("Directory does not exist: {}", data_dir);
            }
        }
    }

    tracing::info!("Application shutting down");
    Ok(())
}
