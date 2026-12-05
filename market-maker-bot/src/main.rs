//! mm_v2 — Polymarket BTC 5m market maker v2 (request governor, book-anchored fair value, toxic-zone filter).
//!
//!   MODE=paper (default): live data, virtual orders through the same order manager, live-measured delays
//!   MODE=live:            real post-only GTC BUY orders on both tokens
//!   MODE=selftest:        one-shot check of every live API piece
//!   MODE=probe:           order/cancel delay at fixed numbers of requests in flight (1c orders)
//!
//! Settings: .env / environment, see .env.example.  Logs: $LOG_DIR/<run>/{fills,windows,orders,state}.jsonl

mod clob;
mod config;
mod engine;
mod events;
mod fair;
mod feeds;
mod paper;
mod probe;
mod parse;
mod secret;
mod selftest;
mod strategy;

use config::{Config, Mode};
use feeds::{log, note, say};

#[tokio::main]
async fn main() {
    let _ = dotenvy::dotenv();
    if cfg!(feature = "speedtest") {
        // speed_test.exe: only the delay test, whatever the .env says (it may be another bot's .env with MODE=live)
        std::env::set_var("MODE", "probe");
        std::env::set_var("MARKET", "5m");
        std::env::set_var("ORDER_SIZE_SHARES", "5");
        std::env::set_var("LOG_DIR", "speedtest");
        if std::env::var("PROBE_MINUTES").is_err() { std::env::set_var("PROBE_MINUTES", "10"); }
        std::env::remove_var("PROBE_LEVELS");
        println!("Polymarket speed test: 5-share BUY orders at 1c (they do not fill), placed and cancelled, ~10 minutes.");
        println!("Only its own test orders are cancelled; other orders on the account are not touched.
");
    }
    // `mm_v2 seal`: encrypt a key / API secret for .env (enc1. value)
    if std::env::args().nth(1).as_deref() == Some("seal") {
        if let Err(e) = secret::run_cli() { die(1, e); }
        pause();
        return;
    }
    let cfg = match Config::from_env() {
        Ok(c) => c,
        Err(e) => die(2, format!("config error: {e}")),
    };
    if cfg.mode == Mode::Selftest {
        let ok = selftest::run(cfg).await;
        pause();
        std::process::exit(if ok { 0 } else { 1 });
    }
    if cfg.mode == Mode::Probe {
        let ok = probe::run(cfg).await;
        pause();
        std::process::exit(if ok { 0 } else { 1 });
    }
    let run = format!("{}_{}", chrono::Utc::now().format("%Y%m%d_%H%M%S"), if cfg.mode == Mode::Live { "live" } else { "paper" });
    let dir = format!("{}/{}", cfg.log_dir, run);
    let label = if cfg.mode == Mode::Live { "LIVE - real orders" } else { "paper - no orders" };
    if cfg!(feature = "client") {
        std::fs::create_dir_all(&cfg.log_dir).expect("state dir"); // inventory.json (+ run folder with LOG_FILES=1)
        if feeds::files_on() {
            std::fs::create_dir_all(&dir).expect("log dir");
            feeds::set_diag_file(&format!("{dir}/bot.log"));
        }
        note(format!("mm_v2 {} | {label} | order size {} shares", env!("CARGO_PKG_VERSION"), cfg.params.size));
        if feeds::files_on() {
            note(format!("log files: {dir}"));
            log(format!("settings: size {} max_daily_loss {} max_window_cost {} min_free {} heartbeat {} signature_type {} key {} funder {}",
                cfg.params.size, cfg.max_daily_loss_usd, cfg.max_window_cost_usd, cfg.min_free_usd, cfg.heartbeat,
                cfg.signature_type, cfg.key_address, cfg.funder));
        }
    } else {
        std::fs::create_dir_all(&dir).expect("log dir");
        log(format!("mm_v2 {label} | logs {dir}"));
        log(format!("{:?}", cfg));
    }

    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();

    let mut heartbeat = None;
    if cfg.mode == Mode::Live {
        let c = clob::Clob::new(cfg.clone());
        match c.balance_usd().await {
            Ok(b) => note(format!("keys OK, free balance ${b:.2}")),
            Err(e) => die(3, format!("live start-up check failed (keys / signature type?): {e}")),
        }
        if let Err(e) = c.cancel_all().await { say(format!("start-up cancel-all failed: {e}")); }
        let _ = tx.send(engine::Ev::Balance(c.balance_usd().await));
        tokio::spawn(feeds::clob_user(tx.clone(), cfg.api_key.clone(), cfg.api_secret.clone(), cfg.api_passphrase.clone()));
        if cfg.heartbeat { heartbeat = Some(tokio::spawn(heartbeat_loop(c.clone()))); }
    }

    let end_unix = feeds::now_ms() / 1000.0 + cfg.hours * 3600.0;
    tokio::spawn(feeds::binance(tx.clone()));
    tokio::spawn(feeds::chainlink_keyless(tx.clone()));
    tokio::spawn(feeds::ticker(tx.clone()));
    tokio::spawn(engine::window_driver(tx.clone(), end_unix));

    let stop_tx = tx.clone();
    tokio::spawn(async move {
        shutdown_signal().await;
        note("stopping: cancelling all orders");
        let _ = stop_tx.send(engine::Ev::Shutdown);
    });

    let first = ((feeds::now_ms() / 1000.0) as i64 / crate::fair::window_s() + 1) * crate::fair::window_s();
    note(format!("waiting for the {} UTC market; one line per market after it settles (a few minutes after it closes)",
        chrono::DateTime::from_timestamp(first, 0).map(|d| d.format("%H:%M").to_string()).unwrap_or_default()));
    let mut eng = engine::Engine::new(cfg.clone(), tx, &dir);
    if cfg.mode == Mode::Live { eng.load_inventory(); }
    eng.run(rx).await;
    if let Some(h) = heartbeat { h.abort(); }
    pause();
}

/// Print an error and exit with `code`, keeping a double-clicked Windows console open so it can be read.
pub fn die(code: i32, msg: impl std::fmt::Display) -> ! {
    eprintln!("{msg}");
    pause();
    std::process::exit(code)
}

/// On Windows with a console attached, wait for Enter (otherwise a double-clicked window closes at once).
pub fn pause() {
    use std::io::IsTerminal;
    if cfg!(windows) && std::io::stdin().is_terminal() {
        eprintln!("
Press Enter to close.");
        let mut s = String::new();
        let _ = std::io::stdin().read_line(&mut s);
    }
}

/// Cancel-on-disconnect: every 5 s. If the bot dies, Polymarket cancels its open orders ~10 s later.
async fn heartbeat_loop(c: clob::Clob) {
    let mut id = String::new();
    let mut fails = 0u32;
    let mut armed = false;
    loop {
        match c.heartbeat(&id).await {
            Ok(next) => {
                if !armed { note("heartbeat on: Polymarket cancels our orders ~10 s after the bot stops"); armed = true; }
                id = next;
                fails = 0;
            }
            Err(e) if e.starts_with("resync:") => { id = e["resync:".len()..].to_string(); }
            Err(e) => {
                fails += 1;
                if !armed && fails >= 3 { say(format!("heartbeat unavailable ({e}); running without cancel-on-disconnect")); return; }
                if armed && fails >= 2 { say(format!("heartbeat failing ({e}); Polymarket cancels open orders if this lasts ~10 s")); }
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).expect("sigterm");
    tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {} }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}
