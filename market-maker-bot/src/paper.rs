//! Virtual exchange for paper mode. Orders are keyed by the engine's order `seq`, so paper and live go through the
//! same order manager (request governor, acks, cancels, fills applied by seq).
//! * an order is live at the exchange from `live_at`; a cancel takes effect at `dead_at`; until then it can fill
//! * on arrival a BUY at or above the best ask is rejected (post-only); otherwise it joins the back of the queue
//! * a taker SELL of this token at <= our price, or a taker BUY of the other token at >= 100 - our price, can fill us:
//!   a trade through our price fills us up to the trade's size, a trade at our price first uses up the queue ahead
//!
//! Latency: `Latency::sample(in_flight)` draws from the delays measured live (twoside run 2026-11-26, research L05)
//! for the number of our own requests already in flight, or a fixed value.

use crate::strategy::Book;
use std::collections::HashSet;

#[derive(Clone, Debug)]
pub struct VOrder {
    pub seq: u64,
    pub side: usize,
    pub price: u16,
    pub rem: f64,
    pub queue: Option<f64>,
    pub live_at: f64,
    pub dead_at: Option<f64>,
}

#[derive(Default)]
pub struct Paper {
    pub orders: Vec<VOrder>,
    /// seqs rejected on arrival (post-only), reported with the ack
    pub rejected: HashSet<u64>,
}

pub struct VFill {
    pub seq: u64,
    pub shares: f64,
}

impl Paper {
    pub fn clear(&mut self) { self.orders.clear(); self.rejected.clear(); }

    pub fn add(&mut self, seq: u64, side: usize, price: u16, size: f64, live_at: f64) {
        self.orders.push(VOrder { seq, side, price, rem: size, queue: None, live_at, dead_at: None });
    }

    /// Cancel one order, effective at `at` (it can still fill before).
    pub fn kill(&mut self, seq: u64, at: f64) {
        for o in self.orders.iter_mut().filter(|o| o.seq == seq) {
            o.dead_at = Some(o.dead_at.map_or(at, |d| d.min(at)));
        }
    }

    /// Activate orders whose latency passed, drop dead ones, record post-only rejections.
    pub fn refresh(&mut self, books: [&Book; 2], now: f64) {
        let mut keep = Vec::with_capacity(self.orders.len());
        for mut o in self.orders.drain(..) {
            if let Some(d) = o.dead_at { if d <= now && o.queue.is_some() { continue; } }
            if o.queue.is_none() && o.live_at <= now {
                if let Some(ba) = books[o.side].best_ask() {
                    if o.price >= ba { self.rejected.insert(o.seq); continue; }
                }
                o.queue = Some(books[o.side].bids.get(&o.price).copied().unwrap_or(0.0));
                if let Some(d) = o.dead_at { if d <= now { continue; } }
            }
            keep.push(o);
        }
        self.orders = keep;
    }

    /// A trade on token `tok_side` (0 UP / 1 DOWN), price in cents, taker side.
    pub fn on_trade(&mut self, tok_side: usize, price_c: f64, size: f64, taker_buy: bool) -> Vec<VFill> {
        let (side, eff) = if !taker_buy { (tok_side, price_c) } else { (1 - tok_side, 100.0 - price_c) };
        let mut left = size;
        let mut out = Vec::new();
        for o in self.orders.iter_mut().filter(|o| o.side == side) {
            let Some(q) = o.queue else { continue };
            if o.rem <= 0.0 || left <= 1e-12 { continue; }
            let px = o.price as f64;
            let fill;
            if eff < px - 0.5 {
                fill = left.min(o.rem);
                left -= fill;
            } else if (eff - px).abs() <= 0.5 {
                let take = left.min(q);
                o.queue = Some(q - take);
                left -= take;
                fill = left.min(o.rem);
                left -= fill;
            } else {
                continue;
            }
            if fill <= 0.0 { continue; }
            o.rem -= fill;
            out.push(VFill { seq: o.seq, shares: fill });
        }
        self.orders.retain(|o| o.rem > 1e-9);
        out
    }

    /// Level size change on a bid: our queue can only shrink.
    pub fn on_bid_level(&mut self, side: usize, price: u16, size: f64) {
        for o in self.orders.iter_mut().filter(|o| o.side == side && o.price == price) {
            if let Some(q) = o.queue { o.queue = Some(q.min(size)); }
        }
    }
}

/// Request delay for paper mode.
#[derive(Clone, Debug)]
pub enum Latency {
    Fixed(f64),
    /// sample the live table for the number of our requests in flight, times a factor
    Live(f64),
}

/// Live order/cancel ack times (ms), 5th..95th percentile in 5% steps, by our requests already in flight at send:
/// 0, 1-2, 3-5, 6-10, 11+ (twoside_h4 live, 2026-11-26, 27k requests; research L05).
const LIVE_Q: [[f64; 19]; 5] = [
    [28., 29., 31., 33., 36., 41., 50., 58., 68., 79., 93., 111., 131., 155., 192., 244., 319., 419., 702.],
    [30., 34., 37., 43., 53., 64., 76., 90., 105., 122., 144., 167., 196., 235., 280., 344., 428., 577., 926.],
    [39., 64., 101., 139., 177., 209., 252., 290., 334., 385., 440., 506., 572., 661., 760., 893., 1116., 1491., 2253.],
    [283., 364., 441., 505., 560., 610., 662., 716., 788., 861., 944., 1037., 1147., 1295., 1477., 1722., 2091., 2711., 3531.],
    [544., 670., 780., 882., 966., 1044., 1114., 1195., 1299., 1396., 1533., 1647., 1756., 1905., 2059., 2287., 2593., 3116., 3634.],
];

impl Latency {
    pub fn parse(v: &str) -> Result<Self, String> {
        let v = v.trim().to_lowercase();
        if v.is_empty() || v == "live" { return Ok(Latency::Live(1.0)); }
        if let Some(x) = v.strip_prefix("live") {
            let f: f64 = x.trim().trim_start_matches(['x', '*', ':']).trim().parse().map_err(|_| format!("PAPER_LATENCY={v}: use live, live x2 or a number of ms"))?;
            return Ok(Latency::Live(f));
        }
        v.parse::<f64>().map(Latency::Fixed).map_err(|_| format!("PAPER_LATENCY={v}: use live, live x2 or a number of ms"))
    }

    /// Delay for a request sent while `in_flight` of ours are outstanding; `u` uniform in [0, 1).
    pub fn sample_u(&self, in_flight: usize, u: f64) -> f64 {
        match self {
            Latency::Fixed(ms) => *ms,
            Latency::Live(f) => {
                let b = match in_flight { 0 => 0, 1..=2 => 1, 3..=5 => 2, 6..=10 => 3, _ => 4 };
                let q = &LIVE_Q[b];
                // piecewise-linear inverse CDF through the 5..95% points, flat tails at the ends
                let x = u * 20.0; // 0..20, point i (0-based) sits at i + 1
                let v = if x <= 1.0 { q[0] } else if x >= 19.0 { q[18] } else {
                    let i = (x - 1.0).floor() as usize;
                    let fr = x - 1.0 - i as f64;
                    q[i] + (q[(i + 1).min(18)] - q[i]) * fr
                };
                v * f
            }
        }
    }

    pub fn sample(&self, in_flight: usize) -> f64 { self.sample_u(in_flight, rand::random::<f64>()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn book(bid: u16, bsz: f64, ask: u16) -> Book {
        let mut b = Book::default();
        b.set(true, bid, bsz);
        b.set(false, ask, 100.0);
        b
    }

    #[test]
    fn queue_then_fill() {
        let mut p = Paper::default();
        let up = book(50, 30.0, 52);
        let dn = book(46, 10.0, 50);
        p.add(1, 0, 50, 10.0, 100.0);
        assert!(p.on_trade(0, 50.0, 100.0, false).is_empty()); // not live yet
        p.refresh([&up, &dn], 100.0);
        assert_eq!(p.orders[0].queue, Some(30.0));
        assert!(p.on_trade(0, 50.0, 25.0, false).is_empty()); // 25 of 30 ahead used
        let f = p.on_trade(0, 50.0, 8.0, false);
        assert!((f[0].shares - 3.0).abs() < 1e-9 && f[0].seq == 1);
        // a taker BUY of DOWN at 51 = a sell of UP at 49, through our 50 bid: fills only the trade's size
        let f = p.on_trade(1, 51.0, 1.0, true);
        assert!((f[0].shares - 1.0).abs() < 1e-9);
        let f = p.on_trade(0, 48.0, 20.0, false); // bigger print through: the remaining 6
        assert!((f[0].shares - 6.0).abs() < 1e-9);
        assert!(p.orders.is_empty());
    }

    #[test]
    fn post_only_reject_and_cancel_latency() {
        let mut p = Paper::default();
        let up = book(50, 30.0, 52);
        let dn = book(46, 10.0, 50);
        p.add(1, 1, 50, 10.0, 100.0); // DOWN bid at the ask 50 -> rejected on arrival
        p.refresh([&up, &dn], 100.0);
        assert!(p.rejected.contains(&1) && p.orders.is_empty());
        p.add(2, 0, 49, 10.0, 100.0);
        p.refresh([&up, &dn], 100.0);
        p.kill(2, 250.0);
        p.add(3, 0, 48, 10.0, 250.0);
        p.refresh([&up, &dn], 200.0);
        let f = p.on_trade(0, 47.0, 50.0, false); // through 49 (still alive), 48 not live yet
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].seq, 2);
        p.refresh([&up, &dn], 260.0);
        assert!(p.orders.iter().all(|o| o.seq == 3));
        // an order cancelled before it ever went live never fills
        p.add(4, 0, 47, 5.0, 300.0);
        p.kill(4, 280.0);
        p.refresh([&up, &dn], 310.0);
        assert!(p.orders.iter().all(|o| o.seq != 4));
    }

    #[test]
    fn latency_table() {
        let l = Latency::Live(1.0);
        assert_eq!(l.sample_u(0, 0.0), 28.0);
        assert_eq!(l.sample_u(0, 0.5), 79.0); // median, nothing in flight
        assert_eq!(l.sample_u(2, 0.5), 122.0);
        assert_eq!(l.sample_u(8, 0.5), 861.0);
        assert_eq!(l.sample_u(30, 0.999), 3634.0);
        assert_eq!(Latency::Live(2.0).sample_u(0, 0.5), 158.0);
        assert_eq!(Latency::Fixed(1000.0).sample_u(9, 0.3), 1000.0);
        assert!(matches!(Latency::parse("live").unwrap(), Latency::Live(f) if f == 1.0));
        assert!(matches!(Latency::parse("live x2").unwrap(), Latency::Live(f) if f == 2.0));
        assert!(matches!(Latency::parse("1000").unwrap(), Latency::Fixed(f) if f == 1000.0));
        assert!(Latency::parse("fast").is_err());
    }
}
