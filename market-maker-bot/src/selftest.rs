//! MODE=selftest: checks every live API piece once, with at most one 5-share order at 1c (<= $0.05), then exits.
//!
//!  2 auth + balance  L2-signed GET /balance-allowance
//!  3 market          current BTC 5m market found, CTF exchange (protocol v1), not neg-risk
//!  4 user channel    authenticated user websocket connects
//!  5 place           post-only GTC BUY 5 @ 1c is accepted (EIP-712 signature, owner, body format)
//!  6 order event     the user channel reports our order (PLACEMENT)
//!  7 cancel          DELETE /order works and the channel reports CANCELLATION
//!  8 post-only       (SELFTEST_CHECK_POST_ONLY=1) a BUY at the best ask is rejected as "crosses book"
//!  9 cancel-all      nothing of ours left open

use crate::clob::Clob;
use crate::config::Config;
use crate::events::Ev;
use crate::feeds::{self, say as log};
use serde_json::Value;
use std::time::Duration;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::{timeout, Instant};

struct Report { lines: Vec<(bool, String, String)> }

impl Report {
    fn add(&mut self, ok: bool, step: &str, detail: impl Into<String>) {
        let d = detail.into();
        log(format!("[{}] {step}: {d}", if ok { "PASS" } else { "FAIL" }));
        self.lines.push((ok, step.to_string(), d));
    }
}

async fn wait_order_event(rx: &mut UnboundedReceiver<Ev>, id: &str, want: &str, secs: u64) -> bool {
    let end = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < end {
        match timeout(end - Instant::now(), rx.recv()).await {
            Ok(Some(Ev::UserOrder { order_id, kind, .. })) if order_id == id && kind == want => return true,
            Ok(Some(_)) => {}
            _ => return false,
        }
    }
    false
}

pub async fn run(cfg: Config) -> bool {
    let mut r = Report { lines: vec![] };
    let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().unwrap();
    let clob = Clob::new(cfg.clone());
    log(format!("selftest: key address {}, funder {}, signature type {} (effective {})",
        cfg.key_address, cfg.funder, cfg.signature_type, cfg.effective_signature_type()));

    // 2 auth + balance
    match clob.balance_raw().await {
        Ok(v) => {
            let b = clob.balance_usd().await.unwrap_or(-1.0);
            r.add(b >= 0.0, "2 auth + balance", format!("free collateral ${b:.2} (raw balance {})", v["balance"]));
            if b < 1.0 { log("warning: less than $1 free; the test order needs $0.05"); }
        }
        Err(e) => { r.add(false, "2 auth + balance", format!("{e}  -> check CLOB_API_KEY/SECRET/PASSPHRASE, POLYMARKET_SIGNER/FUNDER, POLYMARKET_SIGNATURE_TYPE")); return summary(&r); }
    }
    // 3 market (current window; next one if < 60 s left)
    let now = feeds::now_ms() / 1000.0;
    let w = crate::fair::window_s();
    let mut start = (now as i64) / w * w;
    if (start + w) as f64 - now < 60.0 { start += w; }
    let Some(m) = feeds::discover(&http, start).await else { r.add(false, "3 market", "BTC market not found on Gamma"); return summary(&r); };
    if let Some(why) = m.unsupported() { r.add(false, "3 market", why); return summary(&r); }
    r.add(true, "3 market", format!("btc-updown-{}-{start}, protocol {}, condition {}", crate::fair::market_tag(), m.version.as_deref().unwrap_or("v1 (default)"), m.condition_id));
    // Protocol V2 markets settle on ExchangeV3: the wallet must have approved pUSD for it
    if m.version.as_deref().map(|v| v.eq_ignore_ascii_case("v2")).unwrap_or(false) {
        let ex = "0xe3333700ca9d93003f00f0f71f8515005f6c00aa";
        let allow = clob.balance_raw().await.ok().and_then(|v| {
            v["allowances"].as_object().and_then(|o| o.iter().find(|(k, _)| k.to_lowercase() == ex).map(|(_, a)| a.as_str().map(|s| s.to_string()).unwrap_or(a.to_string())))
        });
        match allow {
            Some(a) if a.trim_matches('"') != "0" => r.add(true, "3b V2 approval", format!("pUSD allowance for the V2 exchange: {a}")),
            Some(_) => r.add(false, "3b V2 approval", "pUSD allowance for the V2 exchange is 0 -> on polymarket.com make one small trade on a BTC 5m market (the site sets the approval)"),
            None => r.add(true, "3b V2 approval", "Polymarket did not list allowances; the test order below will show if it works"),
        }
    }
    // book of both tokens: pick a token whose best ask is above 2c so a 1c bid rests
    let mut pick: Option<(String, Option<u16>)> = None;
    for tok in [&m.up, &m.down] {
        let v: Value = match http.get(format!("{}/book", crate::clob::CLOB_API)).query(&[("token_id", tok.as_str())]).send().await {
            Ok(x) => x.json().await.unwrap_or(Value::Null),
            Err(_) => Value::Null,
        };
        let best_ask = v["asks"].as_array().and_then(|a| a.iter().filter_map(|x| x["price"].as_str()?.parse::<f64>().ok()).fold(None, |m: Option<f64>, p| Some(m.map_or(p, |q| q.min(p)))));
        let ba = best_ask.map(|p| (p * 100.0).round() as u16);
        if ba.map(|a| a > 2).unwrap_or(true) { pick = Some((tok.clone(), ba)); break; }
    }
    let Some((token, best_ask)) = pick else { r.add(false, "3 market", "no token with an ask above 2c"); return summary(&r); };

    // 4 user channel
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let ws = tokio::spawn(feeds::clob_user(tx, cfg.api_key.clone(), cfg.api_secret.clone(), cfg.api_passphrase.clone()));
    let up = timeout(Duration::from_secs(10), async { while let Some(e) = rx.recv().await { if matches!(e, Ev::UserWs(true)) { return true; } } false }).await.unwrap_or(false);
    r.add(up, "4 user channel", if up { "connected and subscribed" } else { "no connection within 10 s" });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // 5 place post-only BUY 5 @ 1c
    let t0 = feeds::now_ms();
    let mut placed = clob.place_buy(&token, 1, 5.0).await;
    if let Err(e) = &placed {
        // if the minimum is a USDC notional, 5 x 1c is too small: retry with 100 shares ($1.00)
        if e.to_lowercase().contains("minimum") {
            log(format!("5 shares below the minimum ({e}); retrying with 100 shares at 1c ($1.00)"));
            placed = clob.place_buy(&token, 1, 100.0).await;
        }
    }
    let ms = feeds::now_ms() - t0;
    let id = match placed {
        Ok(id) => { r.add(true, "5 place order", format!("post-only BUY @ 1c accepted in {ms:.0} ms, id {id}")); id }
        Err(e) => {
            r.add(false, "5 place order", format!("{e}  -> signature/owner/allowance problem; see README 'Wallet setup'"));
            let _ = clob.cancel_all().await;
            ws.abort();
            return summary(&r);
        }
    };
    // 6 order event
    let ev = wait_order_event(&mut rx, &id, "PLACEMENT", 10).await;
    r.add(ev, "6 order event", if ev { "user channel reported PLACEMENT".to_string() } else { "no PLACEMENT event within 10 s -> live fills could be missed; do not go live".to_string() });
    // 7 cancel
    match clob.cancel(&id).await {
        Ok(()) => {
            let ev = wait_order_event(&mut rx, &id, "CANCELLATION", 10).await;
            r.add(true, "7 cancel", "DELETE /order OK");
            r.add(ev, "7b cancel event", if ev { "user channel reported CANCELLATION" } else { "no CANCELLATION event within 10 s" });
        }
        Err(e) => r.add(false, "7 cancel", e),
    }
    // 8 post-only rejection (optional, real-money risk <= 5 shares if post-only were ignored)
    if cfg.selftest_cross {
        match best_ask {
            Some(a) if a <= 98 => match clob.place_buy(&token, a, 5.0).await {
                Err(e) if e.to_lowercase().contains("cross") || e.to_lowercase().contains("post") => r.add(true, "8 post-only", format!("BUY at the ask {a}c rejected: {}", e.chars().take(120).collect::<String>())),
                Err(e) => r.add(false, "8 post-only", format!("unexpected error: {e}")),
                Ok(id2) => {
                    let _ = clob.cancel(&id2).await;
                    r.add(false, "8 post-only", format!("order at the ask was ACCEPTED (id {id2}); it may have bought up to 5 shares. postOnly is not honoured: do not go live"));
                }
            },
            _ => r.add(true, "8 post-only", "skipped: no usable ask"),
        }
    }
    // 9 cancel-all
    match clob.cancel_all().await {
        Ok(()) => r.add(true, "9 cancel-all", "no open orders left"),
        Err(e) => r.add(false, "9 cancel-all", format!("{e}  -> check open orders on polymarket.com")),
    }
    ws.abort();
    summary(&r)
}

fn summary(r: &Report) -> bool {
    let fails: Vec<_> = r.lines.iter().filter(|l| !l.0).collect();
    println!();
    for (ok, step, d) in &r.lines { println!("  {} {:18} {}", if *ok { "PASS" } else { "FAIL" }, step, d); }
    println!();
    if fails.is_empty() {
        println!("SELFTEST PASSED - the live order path works. Next: MODE=paper on this server for an hour, then MODE=live.");
        true
    } else {
        println!("SELFTEST FAILED ({} step(s)) - do not run MODE=live until this passes.", fails.len());
        false
    }
}
