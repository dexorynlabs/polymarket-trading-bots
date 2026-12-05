//! Single-threaded engine: every feed sends events here; quoting, order management, fills, settlement and
//! risk checks all happen in one place, so there are no locks and no races on inventory.
//!
//! v2 order path (research L05): one order manager for paper and live.
//!  * request governor: at most MAX_INFLIGHT order requests of ours in flight; cancels go first and are never held
//!  * both sides' orders / cancels go in one request when BATCH=1 (POST /orders, DELETE /orders)
//!  * a resting order is moved only when its target moved >= thr cents, so it keeps its place in the queue
//!  * Binance pull: a fast BTC move cancels the whole market with one request and pauses quoting
//!  * paper mode sends the same requests to a virtual exchange whose delays come from the live table

use crate::clob::Clob;
use crate::config::{Config, Mode};
use crate::fair::{fair_up_scaled, Spot, window_s};
use crate::feeds::{self, log, note, now_ms, say};
use crate::paper::Paper;
use crate::strategy::{fair_value, needs_move, quoting_now, targets, vol_mult, Book};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::OpenOptions;
use std::io::Write;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

pub use crate::events::Ev;
use crate::events::Maker;

/// a Black-Scholes move the book has not followed within this time is dropped from the lead
const LEAD_HOLD_MS: f64 = 3000.0;

struct Win {
    start: i64,
    tokens: [String; 2],
    condition_id: String,
    k: Option<f64>,
    /// "twap" = official RTDS 60 s TWAP at the window start, "own" = own Chainlink average (fallback)
    k_src: &'static str,
    q: [f64; 2],
    cost: f64,
    reb: f64,
    fills: u32,
    /// orders placed, requests sent, Binance pulls this market
    placed: u32,
    reqs: u32,
    pulls: u32,
    /// request delays (ms) finished while this market was current, and the most requests in flight at once
    req_ms: Vec<f64>,
    max_inflight: usize,
    skip_reason: Option<String>,
    /// rejected orders this market: [not enough balance, Polymarket busy / rate limit, other errors]
    rej: [u32; 3],
}

impl Win {
    fn new(start: i64, tokens: [String; 2], condition_id: String, skip_reason: Option<String>) -> Self {
        Win { start, tokens, condition_id, k: None, k_src: "", q: [0.0; 2], cost: 0.0, reb: 0.0, fills: 0, placed: 0, reqs: 0, pulls: 0,
            req_ms: Vec::new(), max_inflight: 0, skip_reason, rej: [0; 3] }
    }
    fn net(&self) -> f64 { self.q[0] - self.q[1] }
}

/// User-channel facts about an order id we have not matched to a placement (yet).
struct Unk { m: f64, ts: f64, asset: String, price: f64, size: f64, since: f64, cancelled: bool, mine: bool }

impl Unk {
    fn new(now: f64) -> Self { Unk { m: 0.0, ts: 0.0, asset: String::new(), price: 0.0, size: 0.0, since: now, cancelled: false, mine: false } }
    fn note(&mut self, asset: &str, price: f64, size: f64) {
        if self.asset.is_empty() { self.asset = asset.to_string(); }
        if self.price <= 0.0 && price > 0.0 { self.price = price; }
        if size > 0.0 { self.size = size; }
    }
}

/// Inventory of a window saved to disk (live), so a restart neither forgets shares nor their cost.
struct Saved { q: [f64; 2], cost: f64, fills: u32, k: Option<f64>, k_src: &'static str }

struct LiveOrder {
    id: Option<String>,
    side: usize,
    price: u16,
    size: f64,
    window: i64,
    applied: f64,
    evt_matched: f64,
    trade_sum: f64,
    cancel_req: bool,
    done: bool,
}

pub struct Engine {
    cfg: Config,
    tx: UnboundedSender<Ev>,
    clob: Option<Clob>,
    http: reqwest::Client,
    spot: Spot,
    books: HashMap<String, Book>,
    next: Option<Win>,
    cur: Option<Win>,
    done: HashMap<i64, Win>,
    started_ms: f64,
    last_rq_ms: f64,
    last_bin_rq_ms: f64,
    // paper
    paper: Paper,
    seen_tx: VecDeque<(String, usize)>,
    seen_set: HashSet<(String, usize)>,
    // order manager (paper + live)
    seq: u64,
    orders: HashMap<u64, LiveOrder>,
    by_id: HashMap<String, u64>,
    active: [Option<u64>; 2],
    /// wanted BUY price per side (None = no order)
    target: [Option<u16>; 2],
    last_place_ms: [f64; 2],
    inflight: usize,
    batch_ok: bool,
    // v2 strategy state
    pause_until: [f64; 2],
    pull_until: f64,
    binhist: VecDeque<(f64, f64)>,
    bs_ref: Option<f64>,
    last_mid: Option<f64>,
    last_mid_ms: f64,
    // live
    seen_trades: HashSet<(String, String)>,
    /// our orders the user channel reported before we knew their id (ack in flight, or a placement that
    /// Polymarket answered with an error but still made: "order timed out"); adopted on tick if no ack claims them
    unknown: HashMap<String, Unk>,
    err_streak: u32,
    place_ms: Vec<f64>,
    user_ws_up: bool,
    balance: Option<f64>,
    // results / risk
    day: i64,
    day_pnl: f64,
    cum_pnl: f64,
    cum_reb: f64,
    windows: u32,
    windows_up: u32,
    halted: Option<String>,
    restore: HashMap<i64, Saved>,
    inv_path: String,
    f_fills: Sink,
    f_win: Sink,
    f_orders: Sink,
    f_state: Sink,
}

type Sink = Box<dyn Write + Send>;

/// Log file in the run directory; the client build writes nothing unless LOG_FILES=1.
fn open(dir: &str, name: &str) -> Sink {
    if !crate::feeds::files_on() { return Box::new(std::io::sink()); }
    Box::new(OpenOptions::new().create(true).append(true).open(format!("{dir}/{name}")).expect("log file"))
}

fn hhmm(start: i64) -> String {
    chrono::DateTime::from_timestamp(start, 0).map(|d| d.format("%H:%M").to_string()).unwrap_or_default()
}

fn median(v: &[f64]) -> f64 {
    if v.is_empty() { return 0.0; }
    let mut v = v.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

fn is_batch_unsupported(e: &str) -> bool {
    e.starts_with("404") || e.starts_with("405") || e.starts_with("http: builder")
}

impl Engine {
    pub fn new(cfg: Config, tx: UnboundedSender<Ev>, run_dir: &str) -> Self {
        let clob = if cfg.mode == Mode::Live { Some(Clob::new(cfg.clone())) } else { None };
        Engine {
            clob,
            http: reqwest::Client::builder().timeout(std::time::Duration::from_secs(10)).build().unwrap(),
            spot: Spot::default(),
            books: HashMap::new(),
            next: None,
            cur: None,
            done: HashMap::new(),
            started_ms: now_ms(),
            last_rq_ms: 0.0,
            last_bin_rq_ms: 0.0,
            paper: Paper::default(),
            seen_tx: VecDeque::new(),
            seen_set: HashSet::new(),
            seq: 0,
            orders: HashMap::new(),
            by_id: HashMap::new(),
            active: [None, None],
            target: [None, None],
            last_place_ms: [0.0, 0.0],
            inflight: 0,
            batch_ok: true,
            pause_until: [0.0; 2],
            pull_until: 0.0,
            binhist: VecDeque::new(),
            bs_ref: None,
            last_mid: None,
            last_mid_ms: 0.0,
            seen_trades: HashSet::new(),
            unknown: HashMap::new(),
            err_streak: 0,
            place_ms: Vec::new(),
            user_ws_up: false,
            balance: None,
            day: (now_ms() / 86_400_000.0) as i64,
            day_pnl: 0.0,
            cum_pnl: 0.0,
            cum_reb: 0.0,
            windows: 0,
            windows_up: 0,
            halted: None,
            restore: HashMap::new(),
            inv_path: format!("{}/inventory.json", cfg.log_dir),
            f_fills: open(run_dir, "fills.jsonl"),
            f_win: open(run_dir, "windows.jsonl"),
            f_orders: open(run_dir, "orders.jsonl"),
            f_state: open(run_dir, "state.jsonl"),
            cfg,
            tx,
        }
    }

    fn save_inventory(&self) {
        let mut m = serde_json::Map::new();
        for w in self.cur.iter().chain(self.done.values()) {
            if w.q[0] + w.q[1] <= 0.0 { continue; }
            m.insert(w.start.to_string(), serde_json::json!({"tokens": w.tokens, "cond": w.condition_id, "q": w.q, "cost": w.cost, "fills": w.fills, "k": w.k, "k_src": w.k_src}));
        }
        let tmp = format!("{}.tmp", self.inv_path);
        if std::fs::write(&tmp, serde_json::Value::Object(m).to_string()).is_ok() { let _ = std::fs::rename(&tmp, &self.inv_path); }
    }

    /// Live start-up: reload saved inventory. Finished windows go straight to settlement, the running one is
    /// restored when it opens.
    pub fn load_inventory(&mut self) {
        let Ok(txt) = std::fs::read_to_string(&self.inv_path) else { return };
        let Ok(serde_json::Value::Object(m)) = serde_json::from_str::<serde_json::Value>(&txt) else { return };
        let now_s = (now_ms() / 1000.0) as i64;
        for (k, v) in m {
            let Ok(start) = k.parse::<i64>() else { continue };
            let q = [v["q"][0].as_f64().unwrap_or(0.0), v["q"][1].as_f64().unwrap_or(0.0)];
            let cost = v["cost"].as_f64().unwrap_or(0.0);
            let fills = v["fills"].as_u64().unwrap_or(0) as u32;
            let kv = v["k"].as_f64();
            let ks: &'static str = if v["k_src"].as_str() == Some("twap") { "twap" } else { "own" };
            if start + window_s() <= now_s {
                let toks = [v["tokens"][0].as_str().unwrap_or_default().to_string(), v["tokens"][1].as_str().unwrap_or_default().to_string()];
                note(format!("restart: settling market {} from before the restart", hhmm(start)));
                let mut w = Win::new(start, toks, v["cond"].as_str().unwrap_or_default().to_string(), Some("restored".into()));
                w.k = kv; w.k_src = ks; w.q = q; w.cost = cost; w.fills = fills;
                self.done.insert(start, w);
                let http = self.http.clone();
                let tx = self.tx.clone();
                tokio::spawn(async move {
                    let up_won = feeds::official(&http, start).await;
                    let _ = tx.send(Ev::Settled { start, up_won });
                });
            } else {
                self.restore.insert(start, Saved { q, cost, fills, k: kv, k_src: ks });
            }
        }
    }

    pub async fn run(mut self, mut rx: UnboundedReceiver<Ev>) {
        while let Some(ev) = rx.recv().await {
            if matches!(ev, Ev::Shutdown) {
                self.shutdown().await;
                return;
            }
            self.handle(ev);
        }
    }

    async fn shutdown(&mut self) {
        log("shutting down");
        if let Some(c) = &self.clob {
            match c.cancel_all().await {
                Ok(()) => note("all orders cancelled"),
                Err(e) => say(format!("cancel-all FAILED: {e}  -> cancel open orders by hand on polymarket.com")),
            }
        }
        note(format!("stopped: {} markets, {} up, P&L {:+.2}", self.windows, self.windows_up, self.cum_pnl));
    }

    fn handle(&mut self, ev: Ev) {
        let now = now_ms();
        let mut market = false;
        match ev {
            Ev::Bin(m) => {
                self.spot.on_binance(m, now);
                self.binhist.push_back((now, m));
                while self.binhist.front().map(|x| x.0 < now - 2000.0).unwrap_or(false) { self.binhist.pop_front(); }
                self.check_pull(now);
                if now - self.last_bin_rq_ms >= self.cfg.bin_requote_ms { self.last_bin_rq_ms = now; market = true; }
            }
            Ev::Chainlink(s, p) => self.spot.on_chainlink(s, p, now),
            Ev::Basis(b) => self.spot.set_basis(b),
            Ev::Twap(s, p) => {
                self.spot.on_twap(s, p);
                // the official strike always wins, also over an earlier fallback
                if let Some(w) = self.cur.as_mut() {
                    let revised = w.k_src == "twap" && w.k.map(|k| (k - p).abs() > 0.01).unwrap_or(false);
                    if s == w.start && (w.k_src != "twap" || revised) {
                        if w.k_src == "own" { log(format!("window {} strike {:.2} (Chainlink estimate, replaces own avg {:.2})", hhmm(w.start), p, w.k.unwrap_or(0.0))); }
                        if revised { log(format!("window {} strike {:.2} (start price revised by Polymarket, was {:.2})", hhmm(w.start), p, w.k.unwrap_or(0.0))); }
                        w.k = Some(p);
                        w.k_src = "twap";
                    }
                }
            }
            Ev::Book { token, bids, asks } => {
                let b = self.books.entry(token).or_default();
                b.bids = bids.into_iter().collect();
                b.asks = asks.into_iter().collect();
                market = true;
            }
            Ev::Level { token, is_bid, px, size } => {
                self.books.entry(token.clone()).or_default().set(is_bid, px, size);
                if is_bid && self.cfg.mode == Mode::Paper {
                    if let Some(s) = self.side_of(&token) { self.paper.on_bid_level(s, px, size); }
                }
                market = true;
            }
            Ev::Trade { token, px, size, taker_buy, tx } => { self.on_trade(&token, px, size, taker_buy, tx, now); market = true; }
            Ev::Tick => self.on_tick(now),
            Ev::Prepare { start, up, down, condition_id, blocked } => self.on_prepare(start, up, down, condition_id, blocked),
            Ev::Open(start) => self.on_open(start),
            Ev::Close(start) => self.on_close(start),
            Ev::Settled { start, up_won } => self.on_settled(start, up_won),
            Ev::Balance(r) => match r {
                Ok(b) => { self.balance = Some(b); }
                Err(e) => note(format!("balance check failed: {e}")),
            },
            Ev::Placed { seq, res, ms } => { self.on_placed(seq, res, ms); market = true; }
            Ev::Cancelled { seq, res } => self.on_cancelled(seq, res),
            Ev::ReqDone { kind, ms, inflight, n, ok } => {
                self.inflight = self.inflight.saturating_sub(1);
                if let Some(w) = self.cur.as_mut() { w.req_ms.push(ms); }
                let _ = writeln!(self.f_orders, "{}", serde_json::json!({"t": now.round(), "ev": "req", "kind": kind, "ms": ms.round(), "inflight": inflight, "n": n, "ok": ok}));
                market = true; // a slot is free
            }
            Ev::NoBatch(e) => {
                if self.batch_ok { say(format!("batch orders not available ({e}); sending one order per request")); }
                self.batch_ok = false;
            }
            Ev::UserWs(up) => {
                self.user_ws_up = up;
                if up { note("Polymarket account feed connected") } else { say("user channel DOWN: quotes pulled until it reconnects") }
                market = true;
            }
            Ev::UserTrade { trade_id, status, makers } => { self.on_user_trade(trade_id, status, makers); market = true; }
            Ev::UserOrder { order_id, size_matched, kind, asset, price, owner, original_size } => {
                self.on_user_order(order_id, size_matched, kind, asset, price, owner, original_size); market = true;
            }
            Ev::Shutdown => {}
        }
        if market { self.requote(now); }
    }

    fn side_of(&self, token: &str) -> Option<usize> {
        self.cur.as_ref().and_then(|w| w.tokens.iter().position(|t| t == token))
    }

    fn books_now(&self) -> Option<(Book, Book)> {
        let w = self.cur.as_ref()?;
        Some((self.books.get(&w.tokens[0]).cloned().unwrap_or_default(), self.books.get(&w.tokens[1]).cloned().unwrap_or_default()))
    }

    /// Black-Scholes fair value of UP now (with the early-market sigma multiplier); None while a feed is stale.
    fn bs_now(&self, now: f64) -> Option<f64> {
        let w = self.cur.as_ref()?;
        if now - self.spot.last_bin_ms > self.cfg.stale_binance_ms || now - self.spot.last_cl_ms > self.cfg.stale_chainlink_ms {
            return None;
        }
        let t = now / 1000.0;
        fair_up_scaled(&self.spot, w.k, w.start, t, vol_mult(&self.cfg.params, t - w.start as f64))
    }

    /// Fair value used for quoting (book anchor + unpriced Black-Scholes move), without updating the lead reference.
    fn fair_peek(&self, now: f64) -> Option<f64> {
        let w = self.cur.as_ref()?;
        let bs = self.bs_now(now)?;
        let micro = self.books.get(&w.tokens[0]).and_then(|b| b.micro());
        fair_value(&self.cfg.params, micro, Some(bs), self.bs_ref)
    }

    /// The Black-Scholes value the book has already priced: reset whenever the UP mid changes, or after LEAD_HOLD_MS.
    fn update_lead_ref(&mut self, now: f64, bs: Option<f64>) {
        let mid = self.cur.as_ref().and_then(|w| self.books.get(&w.tokens[0])).and_then(|b| b.mid());
        if mid != self.last_mid || self.bs_ref.is_none() || now - self.last_mid_ms > LEAD_HOLD_MS {
            self.last_mid = mid;
            self.last_mid_ms = now;
            self.bs_ref = bs;
        }
    }

    /// Fast BTC move: cancel the whole market (one request) and stay out for pull_pause_ms.
    fn check_pull(&mut self, now: f64) {
        let p = &self.cfg.params;
        if p.pull_usd <= 0.0 { return; }
        let Some(&(_, last)) = self.binhist.back() else { return };
        let mv = self.binhist.iter().filter(|x| x.0 >= now - p.pull_ms).map(|x| (last - x.1).abs()).fold(0.0, f64::max);
        if mv < p.pull_usd { return; }
        let was_pulled = now < self.pull_until;
        self.pull_until = now + p.pull_pause_ms;
        self.target = [None, None];
        if was_pulled { return; }
        let Some(start) = self.cur.as_ref().map(|w| w.start) else { return };
        if let Some(w) = self.cur.as_mut() { w.pulls += 1; }
        let open: Vec<u64> = self.orders.iter().filter(|(_, o)| o.window == start && !o.done && !o.cancel_req).map(|(k, _)| *k).collect();
        let _ = writeln!(self.f_orders, "{}", serde_json::json!({"t": now.round(), "ev": "pull", "move": (mv * 100.0).round() / 100.0, "open": open.len()}));
        if !open.is_empty() { self.send_panic(open, now); }
        self.active = [None, None];
    }

    // ------------------------------------------------------------------ quoting
    fn requote(&mut self, now: f64) {
        if self.cur.is_none() || now - self.last_rq_ms < 20.0 { return; }
        self.last_rq_ms = now;
        let (start, net, cost, skip) = {
            let w = self.cur.as_ref().unwrap();
            (w.start, w.net(), w.cost, w.skip_reason.is_some())
        };
        let Some((b0, b1)) = self.books_now() else { return };
        if self.cfg.mode == Mode::Paper { self.paper.refresh([&b0, &b1], now); }
        let p = self.cfg.params.clone();
        let mut quoting = quoting_now(&p, now / 1000.0, start, self.started_ms / 1000.0) && !skip && self.halted.is_none()
            && cost < self.cfg.max_window_cost_usd && now >= self.pull_until;
        if self.cfg.mode == Mode::Live && !self.user_ws_up { quoting = false; } // never quote blind to our own fills
        let bs = self.bs_now(now);
        self.update_lead_ref(now, bs);
        let fair = if quoting && bs.is_some() { fair_value(&p, b0.micro(), bs, self.bs_ref) } else { None };
        let mut tg = targets(&p, fair, net, [b0.best_ask(), b1.best_ask()], quoting);
        for s in 0..2 { if now < self.pause_until[s] { tg[s] = None; } }
        self.target = tg;
        self.reconcile(now);
    }

    /// Bring resting orders in line with `target`, within the request budget.
    fn reconcile(&mut self, now: f64) {
        if !matches!(self.cfg.mode, Mode::Paper | Mode::Live) { return; }
        let Some(start) = self.cur.as_ref().map(|w| w.start) else { return };
        // 1. cancels: never held back by the governor
        let mut cancels = Vec::new();
        for s in 0..2 {
            if let Some(seq) = self.active[s] {
                let price = self.orders.get(&seq).filter(|o| !o.done).map(|o| o.price);
                if price.is_none() { self.active[s] = None; continue; }
                if needs_move(&self.cfg.params, price, self.target[s]) {
                    self.active[s] = None;
                    cancels.push(seq);
                }
            }
        }
        if !cancels.is_empty() { self.send_cancels(cancels, now); }
        // 2. placements, within MAX_INFLIGHT
        let mut places = Vec::new();
        for s in 0..2 {
            let Some(price) = self.target[s] else { continue };
            if self.active[s].is_some() || now - self.last_place_ms[s] < self.cfg.reprice_min_ms { continue; }
            // at most one placement in flight per side
            if self.orders.values().any(|o| o.side == s && o.window == start && o.id.is_none() && !o.done && !o.cancel_req) { continue; }
            places.push((s, price));
        }
        if places.is_empty() || self.inflight >= self.cfg.max_inflight { return; }
        let batching = self.cfg.batch && self.batch_ok;
        if places.len() == 2 && !batching && self.inflight + 2 > self.cfg.max_inflight {
            // one slot: alternate which side goes first
            let keep = places[(self.seq % 2) as usize];
            places = vec![keep];
        }
        self.send_places(places, now, start);
    }

    fn token(&self, win: i64, side: usize) -> Option<String> {
        let w = if self.cur.as_ref().map(|w| w.start) == Some(win) { self.cur.as_ref() } else { self.done.get(&win) };
        w.map(|w| w.tokens[side].clone())
    }

    fn count_req(&mut self, n: u32) {
        let infl = self.inflight;
        if let Some(w) = self.cur.as_mut() { w.reqs += n; w.max_inflight = w.max_inflight.max(infl); }
    }

    /// Place BUYs (side, price) for window `start`: one request when batching, else one each.
    fn send_places(&mut self, items: Vec<(usize, u16)>, now: f64, start: i64) {
        let size = self.cfg.params.size;
        let mut batch: Vec<(u64, String, u16)> = Vec::new();
        for (s, price) in items {
            let Some(token) = self.token(start, s) else { continue };
            self.seq += 1;
            let seq = self.seq;
            self.orders.insert(seq, LiveOrder { id: None, side: s, price, size, window: start, applied: 0.0, evt_matched: 0.0, trade_sum: 0.0, cancel_req: false, done: false });
            self.active[s] = Some(seq);
            self.last_place_ms[s] = now;
            if let Some(w) = self.cur.as_mut() { w.placed += 1; }
            batch.push((seq, token, price));
        }
        if batch.is_empty() { return; }
        let tx = self.tx.clone();
        let batching = self.cfg.batch && self.batch_ok && batch.len() > 1;
        match self.cfg.mode {
            Mode::Paper => {
                // the virtual exchange: one request (batched) or one per order, each with its own delay
                let groups: Vec<Vec<(u64, String, u16)>> = if batching { vec![batch] } else { batch.into_iter().map(|b| vec![b]).collect() };
                for g in groups {
                    let infl = self.inflight;
                    let lat = self.cfg.paper_latency.sample(infl);
                    self.inflight += 1;
                    self.count_req(1);
                    let n = g.len();
                    for (seq, _, price) in &g {
                        let side = self.orders[seq].side;
                        self.paper.add(*seq, side, *price, size, now + lat);
                    }
                    let tx = tx.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(std::time::Duration::from_secs_f64(lat / 1000.0)).await;
                        for (seq, _, _) in g { let _ = tx.send(Ev::Placed { seq, res: Ok(format!("paper-{seq}")), ms: lat }); }
                        let _ = tx.send(Ev::ReqDone { kind: "place", ms: lat, inflight: infl, n, ok: true });
                    });
                }
            }
            Mode::Live => {
                let clob = self.clob.clone().unwrap();
                if batching {
                    let infl = self.inflight;
                    self.inflight += 1;
                    self.count_req(1);
                    tokio::spawn(async move {
                        let t0 = now_ms();
                        let req: Vec<(String, u16, f64)> = batch.iter().map(|(_, t, p)| (t.clone(), *p, size)).collect();
                        let res = clob.place_batch(&req).await;
                        let ms = now_ms() - t0;
                        let ok = res.is_ok();
                        match res {
                            Ok(rs) => { for ((seq, _, _), r) in batch.iter().zip(rs) { let _ = tx.send(Ev::Placed { seq: *seq, res: r, ms }); } }
                            Err(e) => {
                                if is_batch_unsupported(&e) { let _ = tx.send(Ev::NoBatch(e.chars().take(120).collect())); }
                                let e = if is_batch_unsupported(&e) { format!("batch unsupported: {e}") } else { e };
                                for (seq, _, _) in &batch { let _ = tx.send(Ev::Placed { seq: *seq, res: Err(e.clone()), ms }); }
                            }
                        }
                        let _ = tx.send(Ev::ReqDone { kind: "place", ms, inflight: infl, n: batch.len(), ok });
                    });
                } else {
                    for (seq, token, price) in batch {
                        let infl = self.inflight;
                        self.inflight += 1;
                        self.count_req(1);
                        let (clob, tx) = (clob.clone(), tx.clone());
                        tokio::spawn(async move {
                            let t0 = now_ms();
                            let res = clob.place_buy(&token, price, size).await;
                            let ms = now_ms() - t0;
                            let ok = res.is_ok();
                            let _ = tx.send(Ev::Placed { seq, res, ms });
                            let _ = tx.send(Ev::ReqDone { kind: "place", ms, inflight: infl, n: 1, ok });
                        });
                    }
                }
            }
            _ => {}
        }
    }

    /// Cancel orders by seq. Orders whose placement is still in flight are cancelled as soon as the ack arrives.
    fn send_cancels(&mut self, seqs: Vec<u64>, now: f64) {
        let mut with_id: Vec<(u64, String)> = Vec::new();
        for seq in seqs {
            let Some(o) = self.orders.get_mut(&seq) else { continue };
            if o.cancel_req || o.done { continue; }
            o.cancel_req = true;
            let _ = writeln!(self.f_orders, "{}", serde_json::json!({"t": now.round(), "ev": "cancel_sent", "seq": seq, "id": o.id}));
            if let Some(id) = o.id.clone() { with_id.push((seq, id)); }
        }
        if with_id.is_empty() { return; }
        let tx = self.tx.clone();
        let batching = self.cfg.batch && self.batch_ok && with_id.len() > 1;
        match self.cfg.mode {
            Mode::Paper => {
                let groups: Vec<Vec<(u64, String)>> = if batching { vec![with_id] } else { with_id.into_iter().map(|x| vec![x]).collect() };
                for g in groups {
                    let infl = self.inflight;
                    let lat = self.cfg.paper_latency.sample(infl);
                    self.inflight += 1;
                    self.count_req(1);
                    for (seq, _) in &g { self.paper.kill(*seq, now + lat); }
                    let n = g.len();
                    let tx = tx.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(std::time::Duration::from_secs_f64(lat / 1000.0)).await;
                        for (seq, _) in g { let _ = tx.send(Ev::Cancelled { seq, res: Ok(()) }); }
                        let _ = tx.send(Ev::ReqDone { kind: "cancel", ms: lat, inflight: infl, n, ok: true });
                    });
                }
            }
            Mode::Live => {
                let clob = self.clob.clone().unwrap();
                if batching {
                    let infl = self.inflight;
                    self.inflight += 1;
                    self.count_req(1);
                    tokio::spawn(async move {
                        let t0 = now_ms();
                        let ids: Vec<String> = with_id.iter().map(|x| x.1.clone()).collect();
                        let res = clob.cancel_batch(&ids).await;
                        let ms = now_ms() - t0;
                        let ok = res.is_ok();
                        match res {
                            Ok(done) => {
                                for (seq, id) in &with_id {
                                    let r = if done.contains(id) { Ok(()) } else { Err("not cancelled (filled or already gone)".to_string()) };
                                    let _ = tx.send(Ev::Cancelled { seq: *seq, res: r });
                                }
                            }
                            Err(e) => {
                                if is_batch_unsupported(&e) {
                                    let _ = tx.send(Ev::NoBatch(e.chars().take(120).collect()));
                                    // fall back to single cancels right away
                                    for (seq, id) in &with_id {
                                        let r = clob.cancel(id).await;
                                        let _ = tx.send(Ev::Cancelled { seq: *seq, res: r });
                                    }
                                } else {
                                    for (seq, _) in &with_id { let _ = tx.send(Ev::Cancelled { seq: *seq, res: Err(e.clone()) }); }
                                }
                            }
                        }
                        let _ = tx.send(Ev::ReqDone { kind: "cancel", ms, inflight: infl, n: with_id.len(), ok });
                    });
                } else {
                    for (seq, id) in with_id {
                        let infl = self.inflight;
                        self.inflight += 1;
                        self.count_req(1);
                        let (clob, tx) = (clob.clone(), tx.clone());
                        tokio::spawn(async move {
                            let t0 = now_ms();
                            let res = clob.cancel(&id).await;
                            let ms = now_ms() - t0;
                            let ok = res.is_ok();
                            let _ = tx.send(Ev::Cancelled { seq, res });
                            let _ = tx.send(Ev::ReqDone { kind: "cancel", ms, inflight: infl, n: 1, ok });
                        });
                    }
                }
            }
            _ => {}
        }
    }

    /// Cancel every open order of this market in one request (Binance pull).
    fn send_panic(&mut self, seqs: Vec<u64>, now: f64) {
        let mut pending = Vec::new();
        for seq in &seqs {
            if let Some(o) = self.orders.get_mut(seq) {
                o.cancel_req = true;
                if o.id.is_some() { pending.push(*seq); }
            }
        }
        let tx = self.tx.clone();
        let infl = self.inflight;
        match self.cfg.mode {
            Mode::Paper => {
                let lat = self.cfg.paper_latency.sample(infl);
                self.inflight += 1;
                self.count_req(1);
                for seq in &pending { self.paper.kill(*seq, now + lat); }
                let n = pending.len();
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_secs_f64(lat / 1000.0)).await;
                    for seq in pending { let _ = tx.send(Ev::Cancelled { seq, res: Ok(()) }); }
                    let _ = tx.send(Ev::ReqDone { kind: "pull", ms: lat, inflight: infl, n, ok: true });
                });
            }
            Mode::Live => {
                let Some(cond) = self.cur.as_ref().map(|w| w.condition_id.clone()) else { return };
                let clob = self.clob.clone().unwrap();
                self.inflight += 1;
                self.count_req(1);
                tokio::spawn(async move {
                    let t0 = now_ms();
                    let res = clob.cancel_market(&cond).await;
                    let ms = now_ms() - t0;
                    let ok = res.is_ok();
                    for seq in &pending {
                        let r = match &res { Ok(()) => Ok(()), Err(e) => Err(e.clone()) };
                        let _ = tx.send(Ev::Cancelled { seq: *seq, res: r });
                    }
                    let _ = tx.send(Ev::ReqDone { kind: "pull", ms, inflight: infl, n: pending.len(), ok });
                });
            }
            _ => {}
        }
    }

    fn on_placed(&mut self, seq: u64, mut res: Result<String, String>, ms: f64) {
        if self.cfg.mode == Mode::Paper {
            // the virtual exchange decides post-only rejections when the order arrives
            if let Some((b0, b1)) = self.books_now() { self.paper.refresh([&b0, &b1], now_ms()); }
            if self.paper.rejected.remove(&seq) { res = Err("400 Bad Request: {\"error\":\"invalid post-only order: order crosses book\"}".into()); }
        }
        self.place_ms.push(ms);
        let Some(o) = self.orders.get_mut(&seq) else { return };
        match res {
            Ok(id) => {
                self.err_streak = 0;
                o.id = Some(id.clone());
                if let Some(u) = self.unknown.remove(&id) {
                    o.evt_matched = o.evt_matched.max(u.m);
                    o.trade_sum += u.ts;
                }
                self.by_id.insert(id.clone(), seq);
                let line = serde_json::json!({"t": now_ms().round(), "ev": "placed", "seq": seq, "id": id, "side": o.side, "px": o.price, "sz": o.size, "ms": ms.round(), "win": o.window});
                let _ = writeln!(self.f_orders, "{line}");
                if o.cancel_req {
                    o.cancel_req = false;
                    self.send_cancels(vec![seq], now_ms());
                }
                // a fill may have arrived before we knew the id
                self.apply_matched(seq);
            }
            Err(e) => {
                let side = o.side;
                o.done = true;
                if self.active[side] == Some(seq) { self.active[side] = None; }
                let (price, size, win) = (o.price, o.size, o.window);
                let el = e.to_lowercase();
                // "marketable BUY ... min size $1" = a sub-$1 order that would cross: same as a post-only reject
                let normal = el.contains("cross") || el.contains("post-only") || el.contains("post only") || el.contains("lower than the minimum")
                    || el.contains("marketable") || el.contains("batch unsupported");
                let balance = el.contains("not enough balance");
                // Polymarket overloaded / not answering. The order may still have been placed: if so the user channel
                // reports it and it is adopted (tracked + cancelled) by adopt_orphans.
                let busy = ["425", "429", "500", "502", "503", "504"].iter().any(|c| el.starts_with(c))
                    || el.contains("timed out") || el.contains("timeout") || el.contains("error sending request");
                let what = format!("{} {price}c x{size}", if side == 0 { "UP" } else { "DOWN" });
                let short: String = e.chars().take(200).collect();
                if normal || balance || busy {
                    // pause this side: ~1 s, or ~10 s when out of money (it only comes back when a market is claimed)
                    let pause = if balance { 10_000.0 } else { 1000.0 };
                    self.last_place_ms[side] = now_ms() + pause - self.cfg.reprice_min_ms;
                } else {
                    self.err_streak += 1;
                }
                let k = if balance { Some(0) } else if busy { Some(1) } else if !normal { Some(2) } else { None };
                let first = match (k, self.cur.as_mut().filter(|w| w.start == win)) {
                    (Some(k), Some(w)) => { w.rej[k] += 1; w.rej[k] == 1 }
                    (Some(_), None) => true,
                    _ => false,
                };
                if balance && first {
                    say(format!("market {}: order {what} rejected, not enough balance. Waiting for money from settled markets (count in the market line)", hhmm(win)));
                } else if busy && first {
                    say(format!("market {}: Polymarket busy / not answering ({short}). Retrying every second; orders it placed anyway are found and tracked", hhmm(win)));
                } else if k == Some(2) {
                    say(format!("ORDER ERROR {what}: {short}  ({} in a row, the bot halts at 20)", self.err_streak));
                } else {
                    log(format!("order rejected ({what}): {short}"));
                }
                let _ = writeln!(self.f_orders, "{}", serde_json::json!({"t": now_ms().round(), "ev": "rejected", "seq": seq, "err": e}));
                if self.err_streak >= 20 && self.halted.is_none() {
                    self.halted = Some(format!("20 order errors in a row, last: {e}"));
                    say(format!("HALT: {}", self.halted.as_ref().unwrap()));
                }
            }
        }
    }

    fn on_cancelled(&mut self, seq: u64, res: Result<(), String>) {
        if let Some(o) = self.orders.get_mut(&seq) {
            // ok, or usually "already filled / not found"; fills are tracked separately via the user channel
            o.done = true;
            let line = match res {
                Ok(()) => serde_json::json!({"t": now_ms().round(), "ev": "cancelled", "seq": seq}),
                Err(e) => serde_json::json!({"t": now_ms().round(), "ev": "cancel_err", "seq": seq, "err": e}),
            };
            let _ = writeln!(self.f_orders, "{line}");
        }
    }

    fn on_user_trade(&mut self, trade_id: String, status: String, makers: Vec<Maker>) {
        // known orders, plus unknown ones on this bot's markets that are ours (same API key) or may belong to a
        // placement whose ack is still in flight (claimed by the ack, never adopted unless ours)
        let waiting = self.awaiting_ack();
        let makers: Vec<Maker> = makers.into_iter()
            .filter(|m| self.by_id.contains_key(&m.order_id)
                || (self.find_token(&m.asset).is_some() && (m.owner == self.cfg.api_key || waiting)))
            .collect();
        for m in &makers {
            let _ = writeln!(self.f_orders, "{}", serde_json::json!({"t": now_ms().round(), "ev": "trade", "trade": trade_id, "status": status,
                "seq": self.by_id.get(&m.order_id), "id": m.order_id, "amt": m.amount, "px": m.price}));
        }
        if status == "FAILED" {
            say(format!("WARNING: a trade FAILED on chain ({trade_id}); inventory may be overstated"));
            return;
        }
        for m in makers {
            if !self.seen_trades.insert((trade_id.clone(), m.order_id.clone())) { continue; }
            let Some(&seq) = self.by_id.get(&m.order_id) else {
                let mine = m.owner == self.cfg.api_key;
                let u = self.unknown.entry(m.order_id).or_insert_with(|| Unk::new(now_ms()));
                u.ts += m.amount;
                u.mine |= mine;
                u.note(&m.asset, m.price, 0.0);
                continue;
            };
            if let Some(o) = self.orders.get_mut(&seq) { o.trade_sum += m.amount; }
            self.apply_matched(seq);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn on_user_order(&mut self, order_id: String, size_matched: f64, kind: String, asset: String, price: f64, owner: String, original_size: f64) {
        let Some(&seq) = self.by_id.get(&order_id) else {
            let mine = owner == self.cfg.api_key;
            if self.find_token(&asset).is_some() && (mine || self.awaiting_ack()) {
                let u = self.unknown.entry(order_id).or_insert_with(|| Unk::new(now_ms()));
                u.mine |= mine;
                u.m = u.m.max(size_matched);
                u.note(&asset, price, original_size);
                if kind == "CANCELLATION" { u.cancelled = true; }
            }
            return;
        };
        let _ = writeln!(self.f_orders, "{}", serde_json::json!({"t": now_ms().round(), "ev": "order_event", "kind": kind, "seq": seq, "matched": size_matched}));
        if let Some(o) = self.orders.get_mut(&seq) {
            o.evt_matched = o.evt_matched.max(size_matched);
            if kind == "CANCELLATION" { o.done = true; }
        }
        self.apply_matched(seq);
    }

    /// Any of our placements still waiting for its order id?
    fn awaiting_ack(&self) -> bool {
        self.orders.values().any(|o| o.id.is_none() && !o.done)
    }

    /// (window start, side) of one of this bot's tokens: current, finished-but-unsettled or next window.
    fn find_token(&self, asset: &str) -> Option<(i64, usize)> {
        let side = |w: &Win| w.tokens.iter().position(|t| t == asset).map(|s| (w.start, s));
        self.cur.as_ref().and_then(side)
            .or_else(|| self.done.values().find_map(side))
            .or_else(|| self.next.as_ref().and_then(side))
    }

    /// Orders of ours that no placement ack claimed: Polymarket answered "timed out" / 5xx / no answer, but made the
    /// order anyway. Count their fills like any order and cancel them. Waits until no ack is in flight (or 12 s,
    /// beyond the 10 s HTTP timeout) so a normal slow ack is never mistaken for an orphan.
    fn adopt_orphans(&mut self, now: f64) {
        if self.unknown.is_empty() || self.cfg.mode != Mode::Live { return; }
        let waiting = self.awaiting_ack();
        let ids: Vec<String> = self.unknown.iter()
            .filter(|(_, u)| now - u.since > if waiting { 12_000.0 } else { 1_500.0 })
            .map(|(k, _)| k.clone()).collect();
        for id in ids {
            let u = self.unknown.remove(&id).unwrap();
            if !u.mine { continue; } // unclaimed and not provably ours: drop
            let Some((win, side)) = self.find_token(&u.asset) else { continue };
            if u.price <= 0.0 { continue; }
            let price = (u.price * 100.0).round() as u16;
            let size = if u.size > 0.0 { u.size } else { self.cfg.params.size.max(u.m).max(u.ts) };
            self.seq += 1;
            let seq = self.seq;
            self.orders.insert(seq, LiveOrder { id: Some(id.clone()), side, price, size, window: win, applied: 0.0,
                evt_matched: u.m, trade_sum: u.ts, cancel_req: false, done: u.cancelled });
            self.by_id.insert(id.clone(), seq);
            let what = format!("{} {price}c x{size}", if side == 0 { "UP" } else { "DOWN" });
            say(format!("market {}: found order {what} that Polymarket reported as failed; tracking its fills ({:.1} so far){}",
                hhmm(win), u.m.max(u.ts), if u.cancelled { "" } else { " and cancelling it" }));
            let _ = writeln!(self.f_orders, "{}", serde_json::json!({"t": now.round(), "ev": "adopted", "seq": seq, "id": id, "side": side,
                "px": price, "sz": size, "win": win, "matched": u.m, "trade_sum": u.ts, "cancelled": u.cancelled}));
            self.apply_matched(seq);
            self.send_cancels(vec![seq], now);
        }
    }

    /// Bring inventory in line with the largest matched size reported for an order.
    fn apply_matched(&mut self, seq: u64) {
        let Some(o) = self.orders.get_mut(&seq) else { return };
        let m = o.evt_matched.max(o.trade_sum).min(o.size);
        let d = m - o.applied;
        if d <= 1e-9 { return; }
        o.applied = m;
        let (side, price, win, full) = (o.side, o.price, o.window, m >= o.size - 1e-6);
        if full {
            o.done = true;
            if self.active[side] == Some(seq) { self.active[side] = None; }
        }
        self.book_fill(win, side, price, d);
    }

    fn book_fill(&mut self, win: i64, side: usize, price: u16, shares: f64) {
        let now = now_ms();
        let fair = self.fair_peek(now);
        let bs = self.bs_now(now);
        let pause = self.cfg.params.fill_pause_s * 1000.0;
        let is_cur = self.cur.as_ref().map(|w| w.start) == Some(win);
        if is_cur && pause > 0.0 { self.pause_until[side] = now + pause; }
        let mid = self.cur.as_ref().filter(|_| is_cur).and_then(|w| self.books.get(&w.tokens[side])).and_then(|b| b.mid());
        let w = if is_cur { self.cur.as_mut() } else { self.done.get_mut(&win) };
        let Some(w) = w else { say(format!("WARNING: fill for unknown market {win}")); return };
        let px = price as f64 / 100.0;
        w.q[side] += shares;
        w.cost += shares * px;
        w.reb += 0.2 * crate::fair::fee_rate() * shares * px * (1.0 - px);
        w.fills += 1;
        let own = |f: f64| ((if side == 0 { f } else { 100.0 - f }) * 100.0).round() / 100.0;
        let rec = serde_json::json!({"t": now.round(), "win": win, "sec": ((now / 1000.0 - win as f64) * 100.0).round() / 100.0,
            "side": if side == 0 { "UP" } else { "DOWN" }, "px": price, "sh": shares,
            "fair": fair.map(own), "bs": bs.map(own), "mid": mid, "net": w.net(), "cost": (w.cost * 100.0).round() / 100.0});
        let _ = writeln!(self.f_fills, "{rec}");
        if self.cfg.mode == Mode::Live { self.save_inventory(); }
    }

    // ------------------------------------------------------------------ paper fills
    fn on_trade(&mut self, token: &str, px: f64, size: f64, taker_buy: bool, tx: Option<String>, now: f64) {
        if self.cfg.mode != Mode::Paper { return; }
        let Some(tok_side) = self.side_of(token) else { return };
        let Some((b0, b1)) = self.books_now() else { return };
        self.paper.refresh([&b0, &b1], now);
        let side = if taker_buy { 1 - tok_side } else { tok_side };
        if let Some(h) = tx {
            let key = (h, side);
            if self.seen_set.contains(&key) { return; }
            self.seen_set.insert(key.clone());
            self.seen_tx.push_back(key);
            if self.seen_tx.len() > 5000 { if let Some(k) = self.seen_tx.pop_front() { self.seen_set.remove(&k); } }
        }
        for f in self.paper.on_trade(tok_side, px, size, taker_buy) {
            if let Some(o) = self.orders.get_mut(&f.seq) { o.trade_sum += f.shares; }
            self.apply_matched(f.seq);
        }
    }

    // ------------------------------------------------------------------ timing / windows
    fn on_tick(&mut self, now: f64) {
        self.spot.synth_tick((now / 1000.0).floor() as i64, now);
        self.spot.tick_1s();
        self.adopt_orphans(now);
        let t = now / 1000.0;
        let fair = self.fair_peek(now);
        let bs = self.bs_now(now);
        if let Some(w) = self.cur.as_mut() {
            if w.k.is_none() {
                if let Some(k) = self.spot.twap60.get(&w.start) {
                    w.k = Some(*k);
                    w.k_src = "twap";
                } else if t >= w.start as f64 + self.cfg.k_fallback_s {
                    // official TWAP late: own 60 s Chainlink average until it arrives
                    w.k = self.spot.cl_twap(w.start);
                    if let Some(k) = w.k {
                        w.k_src = "own";
                        log(format!("window {} strike {:.2} (own avg, Chainlink start price not in after {:.0} s)", hhmm(w.start), k, self.cfg.k_fallback_s));
                    }
                }
            }
            let mid = self.books.get(&w.tokens[0]).and_then(|b| b.mid());
            let s = self.spot.s();
            let rec = serde_json::json!({"t": t.round(), "win": w.start, "fair": fair.map(|f| (f * 100.0).round() / 100.0),
                "bs": bs.map(|f| (f * 100.0).round() / 100.0), "mid": mid,
                "dist": match (s, w.k) { (Some(s), Some(k)) => Some(((s - k) * 100.0).round() / 100.0), _ => None }, "net": w.net(),
                "cost": (w.cost * 100.0).round() / 100.0, "inflight": self.inflight, "tgt": self.target});
            let _ = writeln!(self.f_state, "{rec}");
        }
        let day = (now / 86_400_000.0) as i64;
        if day != self.day {
            self.day = day;
            self.day_pnl = 0.0;
            if self.halted.as_deref().map(|h| h.starts_with("daily loss")).unwrap_or(false) {
                self.halted = None;
                note("new UTC day: daily-loss halt lifted, trading again");
            }
        }
        // pauses end on the clock, quotes are pulled on time in a quiet book
        self.requote(now);
    }

    fn on_prepare(&mut self, start: i64, up: String, down: String, condition_id: String, blocked: Option<String>) {
        self.next = Some(Win::new(start, [up, down], condition_id, blocked));
        if let Some(c) = self.clob.clone() {
            let tx = self.tx.clone();
            tokio::spawn(async move { let _ = tx.send(Ev::Balance(c.balance_usd().await)); });
        }
    }

    fn on_open(&mut self, start: i64) {
        // Close and Open of adjacent windows can arrive in either order
        if let Some(old) = self.cur.as_ref().map(|w| w.start) {
            if old != start { self.on_close(old); }
        }
        let Some(mut w) = self.next.take().filter(|w| w.start == start) else { return };
        w.k = self.spot.twap60.get(&start).copied();
        if w.k.is_some() { w.k_src = "twap"; }
        if (now_ms() - self.started_ms) / 1000.0 < self.cfg.params.warmup_s {
            w.skip_reason = Some("warm-up".into());
        }
        if let Some(h) = &self.halted { w.skip_reason = Some(format!("halted: {h}")); }
        // inventory from before a restart (live)
        if let Some(r) = self.restore.remove(&start) {
            w.q = r.q; w.cost = r.cost; w.fills = r.fills;
            if r.k.is_some() && w.k.is_none() { w.k = r.k; w.k_src = r.k_src; }
            note(format!("market {} position restored after restart", hhmm(start)));
        }
        if self.cfg.mode == Mode::Live {
            match self.balance {
                Some(b) if b < self.cfg.min_free_usd => w.skip_reason = Some(format!("free balance ${b:.0} < MIN_FREE_USD {:.0}", self.cfg.min_free_usd)),
                None => w.skip_reason = Some("balance unknown".into()),
                _ => {}
            }
        }
        if let Some(r) = &w.skip_reason { if r != "warm-up" { note(format!("market {} skipped: {r}", hhmm(start))); } }
        self.paper.clear();
        self.target = [None, None];
        self.active = [None, None];
        self.pause_until = [0.0; 2];
        self.bs_ref = None;
        self.last_mid = None;
        self.cur = Some(w);
    }

    fn on_close(&mut self, start: i64) {
        if self.cur.as_ref().map(|w| w.start) != Some(start) { return; } // already closed
        // pull everything (quotes already stopped at T-stop)
        let open: Vec<u64> = self.orders.iter().filter(|(_, o)| o.window == start && !o.done).map(|(k, _)| *k).collect();
        if !open.is_empty() { self.send_cancels(open, now_ms()); }
        let Some(w) = self.cur.take() else { return };
        if let Some(c) = self.clob.clone() {
            let cond = w.condition_id.clone();
            tokio::spawn(async move { if let Err(e) = c.cancel_market(&cond).await { say(format!("WARNING: cancelling this market's orders failed ({e}); the next market start cancels them again")); } });
        }
        self.paper.clear();
        self.target = [None, None];
        self.active = [None, None];
        let toks = w.tokens.clone();
        self.books.retain(|k, _| !toks.contains(k) || self.next.as_ref().map(|n| n.tokens.contains(k)).unwrap_or(false));
        let http = self.http.clone();
        let tx = self.tx.clone();
        tokio::spawn(async move {
            let up_won = feeds::official(&http, start).await;
            let _ = tx.send(Ev::Settled { start, up_won });
        });
        self.done.insert(start, w);
    }

    fn on_settled(&mut self, start: i64, up_won: Option<bool>) {
        let Some(w) = self.done.remove(&start) else { return };
        self.orders.retain(|_, o| o.window != start);
        self.by_id.retain(|_, seq| self.orders.contains_key(seq));
        if self.seen_trades.len() > 50_000 { self.seen_trades.clear(); }
        if self.unknown.len() > 5_000 { self.unknown.clear(); }
        let shares = w.q[0] + w.q[1];
        let Some(up) = up_won else {
            say(format!("market {}: no official result after 15 min - check it on polymarket.com", hhmm(start)));
            return;
        };
        let pnl = if up { w.q[0] } else { w.q[1] } - w.cost;
        if shares > 0.0 || w.skip_reason.is_none() {
            self.windows += 1;
            if pnl > 0.0 { self.windows_up += 1; }
        }
        self.cum_pnl += pnl;
        self.cum_reb += w.reb;
        self.day_pnl += pnl;
        let med = median(&self.place_ms);
        self.place_ms.clear();
        let req_med = median(&w.req_ms);
        let rec = serde_json::json!({"win": start, "up": up, "K": w.k, "K_src": w.k_src, "qu": w.q[0], "qd": w.q[1], "cost": (w.cost * 100.0).round() / 100.0,
            "pnl": (pnl * 1000.0).round() / 1000.0, "reb_est": (w.reb * 1000.0).round() / 1000.0, "fills": w.fills, "placed": w.placed, "reqs": w.reqs,
            "pulls": w.pulls, "skip": w.skip_reason, "rej": w.rej, "cum": (self.cum_pnl * 100.0).round() / 100.0, "day": (self.day_pnl * 100.0).round() / 100.0,
            "place_ms_median": med.round(), "req_ms_median": req_med.round(), "max_inflight": w.max_inflight});
        let _ = writeln!(self.f_win, "{rec}");
        let _ = self.f_fills.flush();
        if self.cfg.mode == Mode::Live { self.save_inventory(); }
        if cfg!(feature = "client") {
            let mut rej = Vec::new();
            if w.rej[0] > 0 { rej.push(format!("{} no balance", w.rej[0])); }
            if w.rej[1] > 0 { rej.push(format!("{} busy", w.rej[1])); }
            if w.rej[2] > 0 { rej.push(format!("{} errors", w.rej[2])); }
            let rej = if rej.is_empty() { String::new() } else { format!("  | rejected: {}", rej.join(", ")) };
            let skip = match &w.skip_reason { Some(r) if shares == 0.0 => format!("  (skipped: {r})"), _ => String::new() };
            note(format!("market {}Z {} won | bought UP {:.0} / DOWN {:.0} sh for ${:.2} | P&L {:+.2} | today {:+.2}  total {:+.2} ({} of {} up) | {} requests, median {:.0} ms{rej}{skip}",
                hhmm(start), if up { "UP" } else { "DOWN" }, w.q[0], w.q[1], w.cost, pnl, self.day_pnl, self.cum_pnl, self.windows_up, self.windows, w.reqs, req_med));
        } else {
            log(format!(
                "window {}Z {}  UP {:.0} / DOWN {:.0} sh  cost ${:.2}  fills {}  pnl {:+.2}  | cum {:+.2} ({} of {} up)  today {:+.2}  reqs {} ({:.0} ms med, max in flight {}), pulls {}{}",
                hhmm(start), if up { "UP  " } else { "DOWN" }, w.q[0], w.q[1], w.cost, w.fills, pnl, self.cum_pnl, self.windows_up, self.windows, self.day_pnl,
                w.reqs, req_med, w.max_inflight, w.pulls,
                if self.cfg.mode == Mode::Live { format!("  free ${:.0}", self.balance.unwrap_or(0.0)) } else { String::new() }
            ));
        }
        if self.day_pnl <= -self.cfg.max_daily_loss_usd && self.halted.is_none() {
            self.halted = Some(format!("daily loss {:.2} hit MAX_DAILY_LOSS_USD {:.0}", self.day_pnl, self.cfg.max_daily_loss_usd));
            say(format!("HALT: {} (resumes next UTC day)", self.halted.as_ref().unwrap()));
        }
    }
}

/// Finds each 5 m window one window ahead, starts its market feed 3 s before it opens, and tells the engine when
/// it opens / closes (the close is sent by its own timer so the next window is never late).
pub async fn window_driver(tx: UnboundedSender<Ev>, end_unix: f64) {
    let http = reqwest::Client::builder().timeout(std::time::Duration::from_secs(10)).build().unwrap();
    let mut nxt = ((now_ms() / 1000.0) as i64 / window_s() + 1) * window_s();
    while (nxt as f64) < end_unix {
        let Some(m) = feeds::discover(&http, nxt).await else {
            say(format!("market {}Z not found on Polymarket, skipped", hhmm(nxt)));
            nxt += window_s();
            continue;
        };
        let blocked = m.unsupported();
        sleep_until_unix(nxt as f64 - 3.0).await;
        tokio::spawn(feeds::clob_market(tx.clone(), [m.up.clone(), m.down.clone()], (nxt + window_s() + 2) as f64));
        let _ = tx.send(Ev::Prepare { start: nxt, up: m.up, down: m.down, condition_id: m.condition_id, blocked });
        sleep_until_unix(nxt as f64).await;
        let _ = tx.send(Ev::Open(nxt));
        let (t2, w) = (tx.clone(), nxt);
        tokio::spawn(async move {
            sleep_until_unix((w + window_s()) as f64).await;
            let _ = t2.send(Ev::Close(w));
        });
        nxt += window_s();
    }
    // last window: wait for its close and settlement, then stop
    sleep_until_unix(nxt as f64 + 420.0).await; // results take ~5.5 min to publish
    let _ = tx.send(Ev::Shutdown);
}

async fn sleep_until_unix(t: f64) {
    let d = t - now_ms() / 1000.0;
    if d > 0.0 { tokio::time::sleep(std::time::Duration::from_secs_f64(d)).await; }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn engine(mode: Mode) -> (Engine, UnboundedReceiver<Ev>) {
        let dir = std::env::temp_dir().join(format!("mmv2_test_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // the same values in every test: env vars are process-wide and tests run in parallel
        for (k, v) in [("MODE", "live"), ("POLYGON_PRIVATE_KEY", "0x1111111111111111111111111111111111111111111111111111111111111111"),
                       ("POLYMARKET_FUNDER", "0x0000000000000000000000000000000000000001"), ("CLOB_API_KEY", "key-1"),
                       ("CLOB_API_SECRET", "c2VjcmV0"), ("CLOB_API_PASSPHRASE", "p"), ("ORDER_SIZE_SHARES", "5"),
                       ("LOG_DIR", dir.to_str().unwrap())] {
            std::env::set_var(k, v);
        }
        let mut cfg = Config::from_env().unwrap();
        cfg.mode = mode;
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let mut e = Engine::new(cfg, tx, dir.to_str().unwrap());
        e.cur = Some(Win::new(1_000_000_200, ["111".into(), "222".into()], "c".into(), None));
        (e, rx)
    }

    fn maker(id: &str, amt: f64, asset: &str, px: f64, owner: &str) -> Maker {
        Maker { order_id: id.into(), amount: amt, asset: asset.into(), price: px, owner: owner.into() }
    }

    #[tokio::test]
    async fn orphan_orders_are_adopted_once() {
        let (mut e, _rx) = engine(Mode::Live);
        // a placement Polymarket answered with "order timed out" but made anyway: PLACEMENT + a 3-share fill, no ack
        e.on_user_order("X".into(), 0.0, "PLACEMENT".into(), "111".into(), 0.45, "key-1".into(), 5.0);
        e.on_user_trade("t1".into(), "MATCHED".into(), vec![maker("X", 3.0, "111", 0.45, "key-1")]);
        e.on_user_trade("t1".into(), "MINED".into(), vec![maker("X", 3.0, "111", 0.45, "key-1")]); // same trade again
        // another user's order on the same market: never ours
        e.on_user_trade("t2".into(), "MATCHED".into(), vec![maker("Z", 9.0, "222", 0.50, "other-key")]);
        e.adopt_orphans(now_ms() + 2_000.0);
        let w = e.cur.as_ref().unwrap();
        assert!((w.q[0] - 3.0).abs() < 1e-9 && w.q[1] == 0.0, "{:?}", w.q);
        assert!((w.cost - 1.35).abs() < 1e-9);
        // later fill of the adopted order routes like a normal order; the cap is its original size
        e.on_user_trade("t3".into(), "MATCHED".into(), vec![maker("X", 4.0, "111", 0.45, "key-1")]);
        assert!((e.cur.as_ref().unwrap().q[0] - 5.0).abs() < 1e-9);
        assert!(e.unknown.is_empty());
    }

    #[tokio::test]
    async fn early_events_are_claimed_by_the_ack_not_adopted() {
        let (mut e, _rx) = engine(Mode::Live);
        e.seq = 1;
        e.orders.insert(1, LiveOrder { id: None, side: 1, price: 40, size: 5.0, window: 1_000_000_200, applied: 0.0, evt_matched: 0.0,
            trade_sum: 0.0, cancel_req: false, done: false });
        // fill reported before the ack (owner format unknown: still buffered while an ack is in flight)
        e.on_user_trade("t1".into(), "MATCHED".into(), vec![maker("Y", 5.0, "222", 0.40, "")]);
        e.adopt_orphans(now_ms() + 2_000.0); // ack still in flight: nothing adopted
        assert_eq!(e.cur.as_ref().unwrap().q, [0.0, 0.0]);
        e.on_placed(1, Ok("Y".into()), 300.0);
        assert!((e.cur.as_ref().unwrap().q[1] - 5.0).abs() < 1e-9);
        e.adopt_orphans(now_ms() + 20_000.0);
        assert!((e.cur.as_ref().unwrap().q[1] - 5.0).abs() < 1e-9); // counted once
    }

    #[tokio::test]
    async fn governor_caps_placements_and_keeps_queue_place() {
        let (mut e, _rx) = engine(Mode::Paper);
        e.cfg.max_inflight = 1;
        e.cfg.batch = false;
        let now = now_ms();
        e.target = [Some(60), Some(30)];
        e.reconcile(now);
        assert_eq!(e.inflight, 1, "one slot -> one request");
        assert_eq!(e.orders.len(), 1);
        e.reconcile(now + 100.0); // still no slot
        assert_eq!(e.orders.len(), 1);
        // the slot frees: the other side goes
        e.inflight = 0;
        e.reconcile(now + 200.0);
        assert_eq!(e.orders.len(), 2);
        // acks
        for seq in [1u64, 2] { e.on_placed(seq, Ok(format!("paper-{seq}")), 50.0); }
        e.paper.rejected.clear();
        e.inflight = 0;
        e.cfg.max_inflight = 2; // a replace = cancel + place
        let before = e.orders.len();
        // target moves 1c: hold (queue place kept); 2c: cancel + replace
        let up_seq = e.active[0].unwrap();
        let up_px = e.orders[&up_seq].price;
        e.target = [Some(up_px + 1), e.target[1]];
        e.reconcile(now + 300.0);
        assert_eq!(e.orders.len(), before);
        assert!(!e.orders[&up_seq].cancel_req);
        e.target = [Some(up_px + 2), e.target[1]];
        e.reconcile(now + 400.0);
        assert!(e.orders[&up_seq].cancel_req, "2c move cancels");
        assert_eq!(e.orders.len(), before + 1, "and places the new price");
        // cancels are never held by the governor
        e.inflight = 5;
        let s1 = e.active[1].unwrap();
        e.target = [e.target[0], None];
        e.reconcile(now + 500.0);
        assert!(e.orders[&s1].cancel_req);
    }

    #[tokio::test]
    async fn batching_sends_both_sides_in_one_request() {
        let (mut e, _rx) = engine(Mode::Paper);
        e.cfg.max_inflight = 1;
        e.cfg.batch = true;
        e.target = [Some(70), Some(20)];
        e.reconcile(now_ms());
        assert_eq!(e.inflight, 1);
        assert_eq!(e.orders.len(), 2);
        assert_eq!(e.cur.as_ref().unwrap().reqs, 1);
    }

    #[tokio::test]
    async fn binance_jump_pulls_everything_once() {
        let (mut e, _rx) = engine(Mode::Paper);
        e.cfg.max_inflight = 4;
        e.target = [Some(70), Some(20)];
        let now = now_ms();
        e.reconcile(now);
        for seq in [1u64, 2] { e.on_placed(seq, Ok(format!("paper-{seq}")), 50.0); }
        e.paper.rejected.clear();
        let reqs = e.cur.as_ref().unwrap().reqs;
        e.binhist.push_back((now, 60_000.0));
        e.binhist.push_back((now + 300.0, 60_015.0)); // +$15 in 300 ms
        e.check_pull(now + 300.0);
        assert!(e.orders.values().all(|o| o.cancel_req));
        assert_eq!(e.cur.as_ref().unwrap().reqs, reqs + 1, "one request for the whole market");
        assert_eq!(e.cur.as_ref().unwrap().pulls, 1);
        assert!(e.pull_until > now + 300.0);
        e.binhist.push_back((now + 400.0, 60_030.0));
        e.check_pull(now + 400.0); // still moving: pause extended, no second request
        assert_eq!(e.cur.as_ref().unwrap().reqs, reqs + 1);
    }

    #[tokio::test]
    async fn fill_pauses_that_side() {
        let (mut e, _rx) = engine(Mode::Paper);
        e.seq = 1;
        e.orders.insert(1, LiveOrder { id: Some("paper-1".into()), side: 0, price: 70, size: 10.0, window: 1_000_000_200, applied: 0.0,
            evt_matched: 0.0, trade_sum: 4.0, cancel_req: false, done: false });
        e.active[0] = Some(1);
        e.apply_matched(1);
        assert!(e.pause_until[0] > now_ms());
        assert_eq!(e.pause_until[1], 0.0);
        assert!((e.cur.as_ref().unwrap().q[0] - 4.0).abs() < 1e-9);
    }
}
