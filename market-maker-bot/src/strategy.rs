//! Order book and the v2 quoting rule (research L04 / L04v / L05).
//!
//! Fair value of UP (cents):  anchor = Polymarket UP microprice, plus the part of the latest Black-Scholes move
//! that the book has not priced yet (`lead`, capped), optionally blended with the Black-Scholes value:
//!     fair = (1 - wbs) * (micro + beta * lead) + wbs * bs
//! Quote, per side (DOWN mirrors with 100 - x):
//!     r = fair - k * net / 10           (net = UP shares - DOWN shares this market)
//!     BUY UP at min(floor(r - h), best ask UP - 1), BUY DOWN at min(floor(100 - r - h), best ask DOWN - 1)
//! A side is not quoted when:
//!   * its own fair value is inside the toxic zone [zone_lo, zone_hi)  (40-59c lost at every slow delay, L05)
//!   * the market is younger than `start_s` (minutes 0-2 lost in both halves of the live data, L04v)
//!   * in the last `stop_s` seconds, during warm-up, without a fair value, or after the net cap.
//! Pause rules (fill pause, Binance pull) live in the engine.

use std::collections::BTreeMap;

#[derive(Default, Clone)]
pub struct Book {
    pub bids: BTreeMap<u16, f64>,
    pub asks: BTreeMap<u16, f64>,
}

impl Book {
    pub fn set(&mut self, is_bid: bool, px: u16, size: f64) {
        let m = if is_bid { &mut self.bids } else { &mut self.asks };
        if size <= 0.0 { m.remove(&px); } else { m.insert(px, size); }
    }
    pub fn best_bid(&self) -> Option<u16> { self.bids.keys().next_back().copied() }
    pub fn best_ask(&self) -> Option<u16> { self.asks.keys().next().copied() }
    pub fn mid(&self) -> Option<f64> {
        Some((self.best_bid()? as f64 + self.best_ask()? as f64) / 2.0)
    }
    /// Size-weighted mid of the top level: leans toward the side with less size (where the price is going).
    pub fn micro(&self) -> Option<f64> {
        let (b, a) = (self.best_bid()?, self.best_ask()?);
        let (qb, qa) = (*self.bids.get(&b)?, *self.asks.get(&a)?);
        if a <= b || qb + qa <= 0.0 { return self.mid(); }
        // a spread wider than 3c says little: fall back to the plain mid
        if a - b > 3 { return self.mid(); }
        Some((b as f64 * qa + a as f64 * qb) / (qb + qa))
    }
}

#[derive(Clone, Debug)]
pub struct Params {
    pub h: f64,        // quote this far below fair, cents
    pub k: f64,        // skew, cents per 10 shares of net inventory
    pub cap: f64,      // max |net| shares before the heavy side stops bidding
    pub size: f64,     // shares per order
    pub stop_s: f64,   // stop quoting this many seconds before the close
    pub start_s: f64,  // no quotes in the first seconds of each market
    pub thr: f64,      // move a resting order only if the target moved >= thr cents (keeps queue place)
    pub warmup_s: f64, // no quotes for this long after start-up (sigma / basis warm-up)
    pub zone_lo: f64,  // no quote on a side whose fair is in [zone_lo, zone_hi)
    pub zone_hi: f64,
    pub wbs: f64,      // weight of the Black-Scholes fair (0 = book-anchored, 1 = old twoside fair)
    pub beta: f64,     // share of the unpriced Black-Scholes move added to the book anchor
    pub lead_cap: f64, // cap of that move, cents
    pub vol_early: f64, // sigma multiplier at the market open (fades to 1 at 240 s), L04
    pub fill_pause_s: f64, // after a fill, that side stays out this long
    pub pull_usd: f64,     // Binance move (USD) within pull_ms that pulls every quote
    pub pull_ms: f64,
    pub pull_pause_ms: f64,
}

impl Default for Params {
    fn default() -> Self {
        Params {
            h: 2.0, k: 4.0, cap: 20.0, size: 10.0, stop_s: 15.0, start_s: 120.0, thr: 2.0, warmup_s: 90.0,
            zone_lo: 40.0, zone_hi: 60.0, wbs: 0.0, beta: 1.0, lead_cap: 15.0, vol_early: 1.5,
            fill_pause_s: 3.0, pull_usd: 12.0, pull_ms: 500.0, pull_pause_ms: 2000.0,
        }
    }
}

/// Combined fair value of UP (cents). `micro` = book microprice, `bs` = Black-Scholes now,
/// `bs_at_book` = Black-Scholes when the book mid last changed (what the book has already priced).
pub fn fair_value(p: &Params, micro: Option<f64>, bs: Option<f64>, bs_at_book: Option<f64>) -> Option<f64> {
    let lead = match (bs, bs_at_book) { (Some(a), Some(b)) => (a - b).clamp(-p.lead_cap, p.lead_cap), _ => 0.0 };
    let anchored = micro.map(|m| (m + p.beta * lead).clamp(0.5, 99.5));
    match (anchored, bs) {
        (Some(a), Some(b)) => Some((1.0 - p.wbs) * a + p.wbs * b),
        (Some(a), None) if p.wbs <= 0.0 => Some(a),
        (None, Some(b)) if p.wbs >= 1.0 => Some(b),
        _ => None,
    }
}

/// Sigma multiplier by seconds into the market: `vol_early` until 120 s, linear to 1.0 at 240 s.
pub fn vol_mult(p: &Params, sec: f64) -> f64 {
    if sec <= 120.0 { p.vol_early } else if sec >= 240.0 { 1.0 } else { p.vol_early + (1.0 - p.vol_early) * (sec - 120.0) / 120.0 }
}

/// Target prices (cents) for BUY UP and BUY DOWN. `asks` = best ask of (UP, DOWN).
pub fn targets(p: &Params, fair: Option<f64>, net: f64, asks: [Option<u16>; 2], quoting: bool) -> [Option<u16>; 2] {
    let Some(f) = fair else { return [None, None] };
    if !quoting { return [None, None]; }
    let r = f - p.k * net / 10.0;
    let raw = [(r - p.h).floor(), (100.0 - r - p.h).floor()];
    let own = [f, 100.0 - f];
    let mut out = [None, None];
    for s in 0..2 {
        let Some(ask) = asks[s] else { continue };
        if own[s] >= p.zone_lo && own[s] < p.zone_hi { continue; }
        let t = raw[s].min(ask as f64 - 1.0);
        if !(1.0..=98.0).contains(&t) { continue; }
        if s == 0 && net >= p.cap { continue; }
        if s == 1 && net <= -p.cap { continue; }
        out[s] = Some(t as u16);
    }
    out
}

/// Whether we are inside the quoting part of the window.
pub fn quoting_now(p: &Params, t: f64, start: i64, started_at: f64) -> bool {
    t >= start as f64 + p.start_s && t < (start + crate::fair::window_s()) as f64 - p.stop_s && t - started_at >= p.warmup_s
}

/// Should a side move from `cur` to `tgt`? Pulling (tgt None) always; repricing only by >= thr cents.
pub fn needs_move(p: &Params, cur: Option<u16>, tgt: Option<u16>) -> bool {
    match (cur, tgt) {
        (None, None) => false,
        (Some(c), Some(t)) => (c as f64 - t as f64).abs() >= p.thr,
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn book(bid: u16, qb: f64, ask: u16, qa: f64) -> Book {
        let mut b = Book::default();
        b.set(true, bid, qb);
        b.set(false, ask, qa);
        b
    }

    #[test]
    fn microprice() {
        assert_eq!(book(60, 100.0, 61, 100.0).micro(), Some(60.5));
        // little size on the ask: price leans to the ask
        assert!((book(60, 300.0, 61, 100.0).micro().unwrap() - 60.75).abs() < 1e-9);
        assert_eq!(book(50, 10.0, 60, 10.0).micro(), Some(55.0)); // wide spread -> mid
    }

    #[test]
    fn fair_anchor_lead_and_blend() {
        let p = Params::default();
        // book 70, BS moved +5 since the book last changed -> 75
        assert_eq!(fair_value(&p, Some(70.0), Some(80.0), Some(75.0)), Some(75.0));
        // lead capped at 15
        assert_eq!(fair_value(&p, Some(50.0), Some(90.0), Some(50.0)), Some(65.0));
        // no BS yet: the book alone
        assert_eq!(fair_value(&p, Some(70.0), None, None), Some(70.0));
        let b = Params { wbs: 1.0, ..Params::default() };
        assert_eq!(fair_value(&b, Some(70.0), Some(80.0), Some(75.0)), Some(80.0)); // old twoside fair
        let half = Params { wbs: 0.5, ..Params::default() };
        assert_eq!(fair_value(&half, Some(70.0), Some(80.0), Some(80.0)), Some(75.0));
        assert_eq!(fair_value(&p, None, Some(80.0), Some(80.0)), None);
    }

    #[test]
    fn toxic_zone_and_skew() {
        let p = Params::default();
        // fair 50: both sides in [40, 60) -> nothing
        assert_eq!(targets(&p, Some(50.0), 0.0, [Some(51), Some(51)], true), [None, None]);
        // fair 70: UP 70 quoted at floor(68), DOWN 30 quoted at floor(28)
        assert_eq!(targets(&p, Some(70.0), 0.0, [Some(71), Some(31)], true), [Some(68), Some(28)]);
        // fair 62 but net +10 long UP -> r 58: UP still quoted (its own fair 62 is outside), lower
        assert_eq!(targets(&p, Some(62.0), 10.0, [Some(63), Some(39)], true), [Some(56), Some(38)]);
        // fair 59.9: UP in zone, DOWN 40.1 in zone too
        assert_eq!(targets(&p, Some(59.9), 0.0, [Some(61), Some(41)], true), [None, None]);
        // caps
        assert_eq!(targets(&p, Some(70.0), 20.0, [Some(71), Some(31)], true)[0], None);
        assert_eq!(targets(&p, Some(70.0), -20.0, [Some(71), Some(31)], true)[1], None);
        // post-only: never at or above the ask
        assert_eq!(targets(&p, Some(80.0), 0.0, [Some(75), Some(21)], true), [Some(74), Some(18)]);
        let off = Params { zone_lo: 0.0, zone_hi: 0.0, ..Params::default() };
        assert_eq!(targets(&off, Some(50.0), 0.0, [Some(51), Some(51)], true), [Some(48), Some(48)]);
    }

    #[test]
    fn vol_profile() {
        let p = Params::default();
        assert_eq!(vol_mult(&p, 10.0), 1.5);
        assert_eq!(vol_mult(&p, 180.0), 1.25);
        assert_eq!(vol_mult(&p, 260.0), 1.0);
    }

    #[test]
    fn window_timing_and_hold() {
        let p = Params::default();
        assert!(!quoting_now(&p, 1119.9, 1000, 0.0)); // first 120 s
        assert!(quoting_now(&p, 1120.0, 1000, 0.0));
        assert!(!quoting_now(&p, 1285.0, 1000, 0.0));
        assert!(!quoting_now(&p, 1200.0, 1000, 1150.0)); // warm-up
        assert!(!needs_move(&p, Some(60), Some(61))); // 1c: keep the queue place
        assert!(needs_move(&p, Some(60), Some(62)));
        assert!(needs_move(&p, Some(60), None));
        assert!(needs_move(&p, None, Some(60)));
    }
}
