//! Websocket feeds and Gamma REST. Every feed reconnects on error and on a silent (stale) stream.

use crate::engine::Ev;
use crate::parse::{fnum, items, parse_market, parse_user};
use futures::{SinkExt, StreamExt};
use serde_json::Value;
use std::time::Duration;
use tokio::sync::mpsc::UnboundedSender;
use tokio::time::{interval, sleep, timeout, Instant};
use tokio_tungstenite::{connect_async, tungstenite::Message};

pub const BIN_WS: &str = "wss://data-stream.binance.vision/ws/btcusdt@bookTicker";
pub const RTDS_WS: &str = "wss://ws-live-data.polymarket.com";
pub const CLOB_WS_MARKET: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
pub const CLOB_WS_USER: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/user";
pub const GAMMA: &str = "https://gamma-api.polymarket.com/markets";

pub fn now_ms() -> f64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs_f64() * 1000.0
}

/// Analysis log files (orders / fills / windows / state jsonl + bot.log): always in the normal build; in the client
/// build only with LOG_FILES=1 (default off = logless).
pub fn files_on() -> bool {
    !cfg!(feature = "client") || std::env::var("LOG_FILES").map(|v| v.trim() == "1").unwrap_or(false)
}

static DIAG: std::sync::Mutex<Option<std::fs::File>> = std::sync::Mutex::new(None);

/// Client build with LOG_FILES=1: every message (also the ones not shown on screen) goes to this file.
pub fn set_diag_file(path: &str) {
    if let Ok(f) = std::fs::OpenOptions::new().create(true).append(true).open(path) {
        if let Ok(mut g) = DIAG.lock() { *g = Some(f); }
    }
}

fn to_file(line: &str) {
    use std::io::Write;
    if let Ok(mut g) = DIAG.lock() {
        if let Some(f) = g.as_mut() { let _ = writeln!(f, "{line}"); }
    }
}

fn stamp_to(console: bool, msg: &str) {
    let line = format!("[{}] {}", chrono::Utc::now().format("%H:%M:%S%.3f"), msg);
    if console { println!("{line}"); }
    to_file(&format!("{} {}", chrono::Utc::now().format("%Y-%m-%d"), line));
}

fn stamp(msg: &str) { stamp_to(true, msg); }

/// Diagnostics (feeds, strike source, rejections...). Not printed in the client build (only to bot.log if LOG_FILES=1).
pub fn log(msg: impl AsRef<str>) {
    stamp_to(!cfg!(feature = "client"), msg.as_ref());
}

/// Status a client may see: start-up, one line per settled market. Client build + QUIET=1 hides it.
pub fn note(msg: impl AsRef<str>) {
    let quiet = cfg!(feature = "client") && std::env::var("QUIET").map(|v| v.trim() == "1").unwrap_or(false);
    stamp_to(!quiet, msg.as_ref());
}

/// Errors, halts and anything that needs a human. Always printed.
pub fn say(msg: impl AsRef<str>) {
    stamp(msg.as_ref());
}

/// Connection trouble: always printed, but at most once a minute per `key` so an outage does not flood the screen.
pub fn warn(key: &'static str, msg: impl AsRef<str>) {
    use std::collections::HashMap;
    use std::sync::Mutex;
    static LAST: Mutex<Option<HashMap<&'static str, f64>>> = Mutex::new(None);
    let now = now_ms();
    if let Ok(mut g) = LAST.lock() {
        let m = g.get_or_insert_with(HashMap::new);
        if m.get(key).map(|t| now - t < 60_000.0).unwrap_or(false) { return; }
        m.insert(key, now);
    }
    stamp(msg.as_ref());
}



/// Binance bookTicker -> Ev::Bin(mid). Reconnects if silent for 10 s.
pub async fn binance(tx: UnboundedSender<Ev>) {
    loop {
        match connect_async(BIN_WS).await {
            Ok((ws, _)) => {
                let (mut w, mut r) = ws.split();
                loop {
                    match timeout(Duration::from_secs(10), r.next()).await {
                        Ok(Some(Ok(Message::Text(t)))) => {
                            if let Ok(m) = serde_json::from_str::<Value>(&t) {
                                if let (Some(b), Some(a)) = (m.get("b").and_then(fnum), m.get("a").and_then(fnum)) {
                                    if tx.send(Ev::Bin((a + b) / 2.0)).is_err() { return; }
                                }
                            }
                        }
                        Ok(Some(Ok(Message::Ping(p)))) => { let _ = w.send(Message::Pong(p)).await; }
                        Ok(Some(Ok(_))) => {}
                        Ok(Some(Err(e))) => { warn("binance", format!("Binance price feed reconnecting: {e}")); break; }
                        Ok(None) => { warn("binance", "Binance price feed reconnecting: closed"); break; }
                        Err(_) => { warn("binance", "Binance price feed reconnecting: silent 10 s"); break; }
                    }
                }
            }
            Err(e) => warn("binance", format!("Binance price feed cannot connect: {e}")),
        }
        sleep(Duration::from_millis(500)).await;
    }
}

const CRYPTO_PRICE: &str = "https://polymarket.com/api/crypto/crypto-price";
const BIN_KLINES: [&str; 2] = ["https://data-api.binance.vision/api/v3/klines", "https://api.binance.com/api/v3/klines"];

fn iso(t: i64) -> String {
    chrono::DateTime::from_timestamp(t, 0).map(|d| d.format("%Y-%m-%dT%H:%M:%SZ").to_string()).unwrap_or_default()
}

/// Strike and basis for the window starting at `start` from the Chainlink start price (Polymarket crypto-price,
/// out ~4 s after the start) and Binance 1 s closes of the minute before: basis = Binance(start-1) - open,
/// K = mean Binance(start-60 .. start-1) - basis.
async fn chainlink_estimate(http: &reqwest::Client, start: i64) -> Result<(f64, f64), String> {
    let r = http.get(CRYPTO_PRICE)
        .query(&[("symbol", "BTC"), ("eventStartTime", iso(start).as_str()), ("variant", "fiveminute"), ("endDate", iso(start + 300).as_str())])
        .header("User-Agent", "Mozilla/5.0").send().await.map_err(|e| format!("crypto-price: {e}"))?;
    let v: Value = r.json().await.map_err(|e| format!("crypto-price: {e}"))?;
    let open = v["openPrice"].as_f64().ok_or("start price not out yet")?;
    let mut last_err = String::new();
    for url in BIN_KLINES {
        let q = [("symbol", "BTCUSDT".to_string()), ("interval", "1s".to_string()), ("startTime", ((start - 60) * 1000).to_string()), ("limit", "60".to_string())];
        let rows = match http.get(url).query(&q).send().await {
            Ok(r) => match r.json::<Value>().await { Ok(Value::Array(a)) => a, Ok(x) => { last_err = format!("klines: {x}"); continue } Err(e) => { last_err = format!("klines: {e}"); continue } },
            Err(e) => { last_err = format!("klines: {e}"); continue }
        };
        let mut px: Vec<(i64, f64)> = rows.iter().filter_map(|k| Some((k[0].as_i64()? / 1000, fnum(&k[4])?))).filter(|(t, _)| *t >= start - 60 && *t < start).collect();
        px.sort_by_key(|x| x.0);
        if px.len() < 45 { last_err = format!("klines: only {} seconds", px.len()); continue; }
        let at = px.last().unwrap().1;
        let basis = at - open;
        let k = px.iter().map(|x| x.1).sum::<f64>() / px.len() as f64 - basis;
        return Ok((basis, k));
    }
    Err(last_err)
}

/// Keyless Chainlink: RTDS price topics moved to PolyBolt (2026-11-30), which needs API keys and a Chainlink
/// Data Streams key. Each window: basis and strike from `chainlink_estimate` (median error vs the official
/// priceToBeat $1.8, max $4.4 over 37 windows on 2026-12-01). Between starts the engine uses Binance - basis.
pub async fn chainlink_keyless(tx: UnboundedSender<Ev>) {
    let http = reqwest::Client::builder().timeout(Duration::from_secs(5)).build().unwrap();
    // Polymarket sometimes revises the first published start price (2026-12-02 21:00 +$10.6, 21:35 +$25.5),
    // so it is fetched again at these seconds into the window and the strike is corrected if it changed.
    const RECHECK_S: [f64; 3] = [20.0, 60.0, 120.0];
    let mut done = 0i64;
    let mut warned = 0i64;
    let mut sent_k = 0.0f64;
    let mut rechecked = 0usize;
    loop {
        let now = now_ms() / 1000.0;
        let start = (now as i64 / 300) * 300;
        let into = now - start as f64;
        if start != done && into >= 2.0 && into < 280.0 {
            match chainlink_estimate(&http, start).await {
                Ok((basis, k)) => {
                    done = start;
                    sent_k = k;
                    rechecked = RECHECK_S.iter().filter(|&&r| into >= r).count();
                    if tx.send(Ev::Basis(basis)).is_err() || tx.send(Ev::Twap(start, k)).is_err() { return; }
                }
                Err(e) => if into >= 15.0 && warned != start { warned = start; warn("chainlink", format!("Chainlink start price not available yet: {e}")); }
            }
        } else if start == done && rechecked < RECHECK_S.len() && into >= RECHECK_S[rechecked] {
            rechecked += 1;
            if let Ok((basis, k)) = chainlink_estimate(&http, start).await {
                if (k - sent_k).abs() > 0.01 {
                    sent_k = k;
                    if tx.send(Ev::Basis(basis)).is_err() || tx.send(Ev::Twap(start, k)).is_err() { return; }
                }
            }
        }
        sleep(Duration::from_millis(1000)).await;
    }
}

/// Polymarket RTDS: Chainlink BTC/USD (settlement source) and its 60 s TWAP.
/// No longer served (moved to PolyBolt 2026-11-30); kept for reference.
#[allow(dead_code)]
/// Reconnects if no Chainlink tick for 15 s or no TWAP for 120 s.
pub async fn rtds(tx: UnboundedSender<Ev>) {
    let sub = serde_json::json!({"action": "subscribe", "subscriptions": [
        {"topic": "crypto_prices_chainlink", "type": "*", "filters": ""},
        {"topic": "crypto_prices_twap_sixty", "type": "update", "filters": ""}]}).to_string();
    loop {
        match connect_async(RTDS_WS).await {
            Ok((ws, _)) => {
                let (mut w, mut r) = ws.split();
                if w.send(Message::Text(sub.clone())).await.is_err() { continue; }
                let mut ping = interval(Duration::from_secs(5));
                let (mut t_cl, mut t_tw) = (Instant::now(), Instant::now());
                loop {
                    if t_cl.elapsed() > Duration::from_secs(15) || t_tw.elapsed() > Duration::from_secs(120) {
                        warn("rtds", "Chainlink price feed reconnecting: stale feed"); break;
                    }
                    tokio::select! {
                        _ = ping.tick() => { if w.send(Message::Text("PING".into())).await.is_err() { break; } }
                        m = timeout(Duration::from_secs(5), r.next()) => match m {
                            Ok(Some(Ok(Message::Text(t)))) => {
                                if !t.starts_with('{') { continue; }
                                let Ok(m) = serde_json::from_str::<Value>(&t) else { continue };
                                let pl = &m["payload"];
                                if pl["symbol"].as_str().map(|s| s.to_lowercase()) != Some("btc/usd".into()) { continue; }
                                let (Some(v), Some(ts)) = (pl.get("value").and_then(fnum), pl.get("timestamp").and_then(fnum)) else { continue };
                                let sec = (ts as i64) / 1000;
                                match m["topic"].as_str() {
                                    Some("crypto_prices_chainlink") => { t_cl = Instant::now(); if tx.send(Ev::Chainlink(sec, v)).is_err() { return; } }
                                    Some("crypto_prices_twap_sixty") => { t_tw = Instant::now(); if tx.send(Ev::Twap(sec, v)).is_err() { return; } }
                                    _ => {}
                                }
                            }
                            Ok(Some(Ok(_))) => {}
                            Ok(Some(Err(e))) => { warn("rtds", format!("Chainlink price feed reconnecting: {e}")); break; }
                            Ok(None) => { warn("rtds", "Chainlink price feed reconnecting: closed"); break; }
                            Err(_) => {}
                        }
                    }
                }
            }
            Err(e) => warn("rtds", format!("Chainlink price feed cannot connect: {e}")),
        }
        sleep(Duration::from_millis(500)).await;
    }
}

/// CLOB market channel for one window's two tokens until `until_unix` (s): book snapshots, level changes, trades.
pub async fn clob_market(tx: UnboundedSender<Ev>, tokens: [String; 2], until_unix: f64) {
    let sub = serde_json::json!({"assets_ids": tokens, "type": "market", "custom_feature_enabled": true}).to_string();
    while now_ms() / 1000.0 < until_unix {
        match connect_async(CLOB_WS_MARKET).await {
            Ok((ws, _)) => {
                let (mut w, mut r) = ws.split();
                if w.send(Message::Text(sub.clone())).await.is_err() { continue; }
                let mut ping = interval(Duration::from_secs(10));
                while now_ms() / 1000.0 < until_unix {
                    tokio::select! {
                        _ = ping.tick() => { if w.send(Message::Text("PING".into())).await.is_err() { break; } }
                        m = timeout(Duration::from_secs(2), r.next()) => match m {
                            Ok(Some(Ok(Message::Text(t)))) => {
                                for it in items(&t) {
                                    for ev in parse_market(&it, &tokens) {
                                        if tx.send(ev).is_err() { return; }
                                    }
                                }
                            }
                            Ok(Some(Ok(_))) => {}
                            Ok(Some(Err(e))) => { warn("clob", format!("Polymarket market feed reconnecting: {e}")); break; }
                            Ok(None) => { warn("clob", "Polymarket market feed reconnecting: closed"); break; }
                            Err(_) => {}
                        }
                    }
                }
            }
            Err(e) => warn("clob", format!("Polymarket market feed cannot connect: {e}")),
        }
        sleep(Duration::from_millis(300)).await;
    }
}



/// CLOB user channel (live): our order updates and trades.
pub async fn clob_user(tx: UnboundedSender<Ev>, key: String, secret: String, pass: String) {
    // no "markets" key = events for all of our markets (docs: user channel)
    let sub = serde_json::json!({"auth": {"apiKey": key, "secret": secret, "passphrase": pass}, "type": "user"}).to_string();
    loop {
        match connect_async(CLOB_WS_USER).await {
            Ok((ws, _)) => {
                let (mut w, mut r) = ws.split();
                if w.send(Message::Text(sub.clone())).await.is_err() { continue; }
                let _ = tx.send(Ev::UserWs(true));
                let mut ping = interval(Duration::from_secs(10));
                loop {
                    tokio::select! {
                        _ = ping.tick() => { if w.send(Message::Text("PING".into())).await.is_err() { break; } }
                        m = timeout(Duration::from_secs(30), r.next()) => match m {
                            Ok(Some(Ok(Message::Text(t)))) => {
                                for it in items(&t) {
                                    if let Some(ev) = parse_user(&it) { if tx.send(ev).is_err() { return; } }
                                }
                            }
                            Ok(Some(Ok(_))) => {}
                            Ok(Some(Err(e))) => { warn("user_ws", format!("Polymarket account feed reconnecting: {e}")); break; }
                            Ok(None) => { warn("user_ws", "Polymarket account feed reconnecting: closed"); break; }
                            Err(_) => { warn("user_ws", "Polymarket account feed reconnecting: silent 30 s"); break; }
                        }
                    }
                }
                let _ = tx.send(Ev::UserWs(false));
            }
            Err(e) => warn("user_ws", format!("Polymarket account feed cannot connect: {e}")),
        }
        sleep(Duration::from_millis(500)).await;
    }
}


/// 1 s ticks aligned to the second.
pub async fn ticker(tx: UnboundedSender<Ev>) {
    loop {
        let ms = now_ms();
        sleep(Duration::from_millis((1000.0 - ms % 1000.0) as u64 + 1)).await;
        if tx.send(Ev::Tick).is_err() { return; }
    }
}

#[derive(Clone, Debug)]
pub struct MarketInfo {
    pub up: String,
    pub down: String,
    pub condition_id: String,
    /// Gamma market protocol version: None / "v1" = CTF exchange; "v2" = Polymarket Protocol V2 (ExchangeV3)
    pub version: Option<String>,
    pub neg_risk: bool,
}

impl MarketInfo {
    /// Why we must not trade this market, if anything.
    pub fn unsupported(&self) -> Option<String> {
        if let Some(v) = &self.version {
            if !v.eq_ignore_ascii_case("v1") && !v.eq_ignore_ascii_case("v2") { return Some(format!("market on protocol {v} (bot signs for v1 and v2 only)")); }
        }
        if self.neg_risk { return Some("neg-risk market (different exchange contract)".into()); }
        None
    }
}

pub async fn discover(http: &reqwest::Client, start: i64) -> Option<MarketInfo> {
    let slug = format!("btc-updown-{}-{start}", crate::fair::market_tag());
    for _ in 0..30 {
        if let Ok(r) = http.get(GAMMA).query(&[("slug", slug.as_str())]).send().await {
            if let Ok(Value::Array(a)) = r.json::<Value>().await {
                if let Some(m) = a.first() {
                    let v2 = m["version"].as_str().map(|v| v.eq_ignore_ascii_case("v2")).unwrap_or(false);
                    let ids = |k: &str| -> Vec<String> {
                        match &m[k] {
                            Value::String(s) => serde_json::from_str(s).unwrap_or_default(),
                            Value::Array(a) => a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect(),
                            _ => vec![],
                        }
                    };
                    // Protocol V2 orders use the position ids (today the same numbers as clobTokenIds)
                    let mut toks = if v2 { ids("positionIds") } else { vec![] };
                    if toks.len() != 2 { toks = ids("clobTokenIds"); }
                    if v2 { for t in &toks { crate::clob::order::mark_v3_token(t); } }
                    let outs: Vec<String> = m["outcomes"].as_str().and_then(|s| serde_json::from_str(s).ok()).unwrap_or_default();
                    if toks.len() == 2 {
                        let up_first = outs.first().map(|o| o.eq_ignore_ascii_case("up")).unwrap_or(true);
                        let (up, down) = if up_first { (toks[0].clone(), toks[1].clone()) } else { (toks[1].clone(), toks[0].clone()) };
                        return Some(MarketInfo {
                            up, down,
                            condition_id: m["conditionId"].as_str().unwrap_or_default().to_string(),
                            version: m["version"].as_str().map(|s| s.to_string()),
                            neg_risk: m["negRisk"].as_bool().unwrap_or(false),
                        });
                    }
                }
            }
        }
        sleep(Duration::from_secs(2)).await;
    }
    None
}

/// Official winner from Gamma outcomePrices once resolved: Some(true) = UP won. Polls up to 15 min.
pub async fn official(http: &reqwest::Client, start: i64) -> Option<bool> {
    let slug = format!("btc-updown-{}-{start}", crate::fair::market_tag());
    for _ in 0..60 {
        if let Ok(r) = http.get(GAMMA).query(&[("slug", slug.as_str()), ("closed", "true")]).send().await {
            if let Ok(Value::Array(a)) = r.json::<Value>().await {
                if let Some(m) = a.first() {
                    let op: Vec<String> = m["outcomePrices"].as_str().and_then(|s| serde_json::from_str(s).ok()).unwrap_or_default();
                    let outs: Vec<String> = m["outcomes"].as_str().and_then(|s| serde_json::from_str(s).ok()).unwrap_or_default();
                    if op.len() == 2 {
                        let (a0, a1) = (op[0].parse::<f64>().unwrap_or(0.5), op[1].parse::<f64>().unwrap_or(0.5));
                        if (a0 == 1.0 && a1 == 0.0) || (a0 == 0.0 && a1 == 1.0) {
                            let up_first = outs.first().map(|o| o.eq_ignore_ascii_case("up")).unwrap_or(true);
                            return Some((a0 == 1.0) == up_first);
                        }
                    }
                }
            }
        }
        sleep(Duration::from_secs(15)).await;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::MarketInfo;

    fn mi(version: Option<&str>, neg_risk: bool) -> MarketInfo {
        MarketInfo { up: "1".into(), down: "2".into(), condition_id: "0x".into(), version: version.map(|s| s.to_string()), neg_risk }
    }

    #[test]
    fn v1_and_v2_markets_are_traded() {
        assert!(mi(None, false).unsupported().is_none());
        assert!(mi(Some("v1"), false).unsupported().is_none());
        assert!(mi(Some("v2"), false).unsupported().is_none());
        assert!(mi(Some("v3"), false).unsupported().unwrap().contains("v3"));
        assert!(mi(Some("v1"), true).unsupported().unwrap().contains("neg-risk"));
    }
}
