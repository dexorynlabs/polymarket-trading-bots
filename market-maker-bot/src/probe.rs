//! MODE=probe: measures Polymarket's order / cancel delay at fixed numbers of our own requests in flight
//! (research L05: is the slow tail ours or Polymarket's?). Uses post-only BUYs at 1c, far below the market,
//! so nothing fills in practice; at most max(PROBE_LEVELS) x ORDER_SIZE_SHARES at 1c rest for about a second.
//!
//! Each round sends, for every level n in PROBE_LEVELS (order rotated each round, so every level sees the same
//! market conditions): n placements at the same instant, then cancels them at the same instant. Plus one batch
//! placement of 2 orders (POST /orders) and one batch cancel (DELETE /orders). Results: probe.jsonl and a table.

use crate::clob::Clob;
use crate::config::Config;
use crate::feeds::{self, now_ms, say};
use serde_json::Value;
use std::io::Write;
use std::time::Duration;

async fn pick_token(http: &reqwest::Client) -> Option<(i64, String)> {
    let now = now_ms() / 1000.0;
    let w = crate::fair::window_s();
    let mut start = (now as i64) / w * w;
    if (start + w) as f64 - now < 75.0 { start += w; }
    let m = feeds::discover(http, start).await?;
    if m.unsupported().is_some() { return None; }
    // the token with the higher bid: a 1c bid there will not fill
    let mut best: Option<(u16, String)> = None;
    for tok in [&m.up, &m.down] {
        let v: Value = http.get(format!("{}/book", crate::clob::CLOB_API)).query(&[("token_id", tok.as_str())]).send().await.ok()?
            .json().await.unwrap_or(Value::Null);
        let bid = v["bids"].as_array().and_then(|a| a.iter().filter_map(|x| x["price"].as_str()?.parse::<f64>().ok()).fold(None, |m: Option<f64>, p| Some(m.map_or(p, |q| q.max(p)))));
        let b = bid.map(|p| (p * 100.0).round() as u16).unwrap_or(0);
        if best.as_ref().map(|x| b > x.0).unwrap_or(true) { best = Some((b, tok.clone())); }
    }
    let (b, tok) = best?;
    if b < 10 { return None; } // both sides near 0: skip this market
    Some((start, tok))
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    if v.is_empty() { return f64::NAN; }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[((v.len() as f64 * p) as usize).min(v.len() - 1)]
}

pub async fn run(cfg: Config) -> bool {
    let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().unwrap();
    let clob = Clob::new(cfg.clone());
    let size = cfg.params.size.max(5.0);
    let levels = cfg.probe_levels.clone();
    let max_level = levels.iter().copied().max().unwrap_or(1);
    let dir = &cfg.log_dir;
    let _ = std::fs::create_dir_all(dir);
    let path = format!("{}/probe_{}.jsonl", dir, chrono::Utc::now().format("%Y%m%d_%H%M%S"));
    let mut out = std::fs::OpenOptions::new().create(true).append(true).open(&path).expect("probe file");
    match clob.balance_usd().await {
        Ok(b) => say(format!("probe: keys OK, free ${b:.2}; levels {levels:?}, {size} shares at 1c, {:.0} min -> {path}", cfg.probe_minutes)),
        Err(e) => { say(format!("probe: key check failed: {e}")); return false; }
    }
    if (max_level as f64) * size * 0.01 > 5.0 { say(format!("probe: note: up to ${:.2} rests at 1c per round", max_level as f64 * size * 0.01)); }
    // only our own orders are ever cancelled (no cancel-all: another bot may use the same account)
    let mut open_ids: std::collections::HashSet<String> = Default::default();
    let end = now_ms() + cfg.probe_minutes * 60_000.0;
    let mut round = 0usize;
    let mut cur: Option<(i64, String)> = None;
    // (kind, level) -> ms
    let mut res: std::collections::BTreeMap<(String, usize), Vec<f64>> = Default::default();
    let mut errs: std::collections::BTreeMap<(String, usize), u32> = Default::default();
    // Ctrl+C: finish the current step, cancel our orders, print the table
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    { let st = stop.clone(); tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() { say("probe: stopping, cancelling test orders..."); st.store(true, std::sync::atomic::Ordering::Relaxed); }
    }); }
    let stopped = || stop.load(std::sync::atomic::Ordering::Relaxed);
    'outer: while now_ms() < end && !stopped() {
        // a token of a market with > 75 s left
        let need_new = cur.as_ref().map(|(s, _)| (*s + crate::fair::window_s()) as f64 - now_ms() / 1000.0 < 60.0).unwrap_or(true);
        if need_new {
            cur = pick_token(&http).await;
            if cur.is_none() { tokio::time::sleep(Duration::from_secs(5)).await; continue; }
        }
        let token = cur.as_ref().unwrap().1.clone();
        let mut order = levels.clone();
        order.rotate_left(round % levels.len().max(1));
        round += 1;
        for &n in &order {
            if stopped() { break 'outer; }
            // n placements at once
            let t_send = now_ms();
            let futs = (0..n).map(|_| { let c = clob.clone(); let tok = token.clone(); async move {
                let t0 = now_ms();
                let r = c.place_buy(&tok, 1, size).await;
                (now_ms() - t0, r)
            } });
            let placed = futures::future::join_all(futs).await;
            let mut ids = Vec::new();
            for (ms, r) in placed {
                let ok = r.is_ok();
                let _ = writeln!(out, "{}", serde_json::json!({"t": t_send.round(), "round": round, "kind": "place", "level": n, "ms": ms.round(), "ok": ok,
                    "err": r.as_ref().err().map(|e| e.chars().take(160).collect::<String>())}));
                if let Ok(id) = r { open_ids.insert(id.clone()); ids.push(id); res.entry(("place".into(), n)).or_default().push(ms); } else { *errs.entry(("place".into(), n)).or_default() += 1; }
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
            // cancel them at once
            let t_send = now_ms();
            let futs = ids.iter().map(|id| { let c = clob.clone(); let id = id.clone(); async move {
                let t0 = now_ms();
                let r = c.cancel(&id).await;
                (now_ms() - t0, r)
            } });
            for ((ms, r), id) in futures::future::join_all(futs).await.into_iter().zip(ids.iter()) {
                let ok = r.is_ok();
                if ok { open_ids.remove(id); }
                let _ = writeln!(out, "{}", serde_json::json!({"t": t_send.round(), "round": round, "kind": "cancel", "level": ids.len(), "ms": ms.round(), "ok": ok}));
                if ok { res.entry(("cancel".into(), n)).or_default().push(ms); } else { *errs.entry(("cancel".into(), n)).or_default() += 1; }
            }
            tokio::time::sleep(Duration::from_millis(1200)).await;
        }
        // batch: 2 orders in one request, then one batch cancel
        let t0 = now_ms();
        let r = clob.place_batch(&[(token.clone(), 1, size), (token.clone(), 1, size)]).await;
        let ms = now_ms() - t0;
        let ids: Vec<String> = match &r { Ok(v) => v.iter().filter_map(|x| x.as_ref().ok().cloned()).collect(), Err(_) => vec![] };
        open_ids.extend(ids.iter().cloned());
        let _ = writeln!(out, "{}", serde_json::json!({"t": t0.round(), "round": round, "kind": "batch_place", "level": 2, "ms": ms.round(), "ok": r.is_ok(),
            "placed": ids.len(), "err": r.as_ref().err().map(|e| e.chars().take(160).collect::<String>())}));
        if r.is_ok() { res.entry(("batch_place".into(), 2)).or_default().push(ms); } else { *errs.entry(("batch_place".into(), 2)).or_default() += 1; }
        tokio::time::sleep(Duration::from_millis(300)).await;
        if !ids.is_empty() {
            let t0 = now_ms();
            let r = clob.cancel_batch(&ids).await;
            let ms = now_ms() - t0;
            let _ = writeln!(out, "{}", serde_json::json!({"t": t0.round(), "round": round, "kind": "batch_cancel", "level": ids.len(), "ms": ms.round(), "ok": r.is_ok(),
                "err": r.as_ref().err().map(|e| e.chars().take(160).collect::<String>())}));
            if r.is_ok() { res.entry(("batch_cancel".into(), 2)).or_default().push(ms); for id in &ids { open_ids.remove(id); } } else {
                *errs.entry(("batch_cancel".into(), 2)).or_default() += 1;
                for id in &ids { if clob.cancel(id).await.is_ok() { open_ids.remove(id); } }
            }
        }
        if round % 5 == 0 {
            say(format!("probe: round {round}, {:.1} min left", (end - now_ms()) / 60_000.0));
        }
        tokio::time::sleep(Duration::from_millis(1500)).await;
    }
    let mut left = 0;
    for id in open_ids.iter() {
        let mut ok = false;
        for _ in 0..3 { if clob.cancel(id).await.is_ok() { ok = true; break; } tokio::time::sleep(Duration::from_millis(500)).await; }
        if !ok { left += 1; }
    }
    if left == 0 { say("probe: all probe orders cancelled"); }
    else { say(format!("probe: {left} test order(s) could not be cancelled: cancel the 1c orders on polymarket.com")); }
    println!();
    println!("  {:13} {:>5} {:>6} {:>7} {:>7} {:>7} {:>6}", "request", "level", "n", "p10 ms", "p50 ms", "p90 ms", "errors");
    let mut keys: Vec<_> = res.keys().chain(errs.keys()).cloned().collect();
    keys.sort();
    keys.dedup();
    for k in keys {
        let mut v = res.get(&k).cloned().unwrap_or_default();
        let e = errs.get(&k).copied().unwrap_or(0);
        println!("  {:13} {:>5} {:>6} {:>7.0} {:>7.0} {:>7.0} {:>6}", k.0, k.1, v.len(), pct(&mut v, 0.1), pct(&mut v, 0.5), pct(&mut v, 0.9), e);
    }
    println!();
    println!("Probe done. Send the file {path} for analysis.");
    true
}
