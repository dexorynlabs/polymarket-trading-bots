//! Spot state and Black-Scholes digital fair value with the 60 s TWAP lock.
//! Port of `research/dryrun/mm_dryrun.py` (Spot, fair_up); v2 adds a sigma multiplier (fair_up_scaled).

use std::collections::BTreeMap;

static WINDOW: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(300);

/// Market length in seconds: 300 (BTC 5m, default) or 3600 (BTC 1h), set once from MARKET at start-up.
pub fn window_s() -> i64 { WINDOW.load(std::sync::atomic::Ordering::Relaxed) }

/// Gamma slug tag of the market: btc-updown-<tag>-<start unix>.
pub fn market_tag() -> &'static str { if window_s() == 3600 { "1h" } else { "5m" } }

/// Taker fee rate of the market (Gamma feeSchedule.rate, 2026-11-27: 5m 0.05, 1h 0.01); used for the rebate estimate.
pub fn fee_rate() -> f64 { if window_s() == 3600 { 0.01 } else { 0.05 } }

/// MARKET=5m (default) or 1h. Both settle on the Chainlink BTC/USD 60 s TWAP at the end vs. at the start.
pub fn set_market(v: &str) -> Result<(), String> {
    let s = match v.trim().to_lowercase().as_str() {
        "" | "5m" => 300,
        "1h" | "60m" => 3600,
        m => return Err(format!("MARKET must be 5m or 1h, got MARKET={m}")),
    };
    WINDOW.store(s, std::sync::atomic::Ordering::Relaxed);
    Ok(())
}

pub fn ncdf(z: f64) -> f64 {
    let z = z.clamp(-10.0, 10.0);
    0.5 * (1.0 + libm::erf(z / std::f64::consts::SQRT_2))
}

/// Binance mid, Chainlink 1 s series, Binance-Chainlink basis (EWMA, half-life 120 ticks),
/// per-second variance of the corrected spot (EWMA, half-life 60 s), RTDS 60 s TWAP topic.
#[derive(Default)]
pub struct Spot {
    pub bin: Option<f64>,
    pub cl: BTreeMap<i64, f64>,
    pub twap60: BTreeMap<i64, f64>,
    pub basis: Option<f64>,
    pub var: Option<f64>,
    last_s: Option<f64>,
    pub last_bin_ms: f64,
    pub last_cl_ms: f64,
}

impl Spot {
    /// Spot on the Chainlink scale: Binance mid minus the basis.
    pub fn s(&self) -> Option<f64> {
        Some(self.bin? - self.basis?)
    }

    pub fn on_binance(&mut self, mid: f64, now_ms: f64) {
        self.bin = Some(mid);
        self.last_bin_ms = now_ms;
    }

    pub fn on_chainlink(&mut self, sec: i64, px: f64, now_ms: f64) {
        self.cl.insert(sec, px);
        self.last_cl_ms = now_ms;
        if let Some(b) = self.bin {
            let d = b - px;
            let a = 1.0 - 0.5f64.powf(1.0 / 120.0);
            self.basis = Some(match self.basis {
                None => d,
                Some(x) => x + (d - x) * a,
            });
        }
        let cut = sec - 1200;
        while let Some((&k, _)) = self.cl.iter().next() {
            if k < cut { self.cl.remove(&k); } else { break; }
        }
    }

    pub fn on_twap(&mut self, sec: i64, px: f64) {
        self.twap60.insert(sec, px);
        let cut = sec - 1200;
        while let Some((&k, _)) = self.twap60.iter().next() {
            if k < cut { self.twap60.remove(&k); } else { break; }
        }
    }

    /// Keyless mode: the basis measured at the last window start.
    pub fn set_basis(&mut self, b: f64) {
        self.basis = Some(b);
    }

    /// Keyless mode: Chainlink-scale tick for second `sec` from Binance minus the basis (no basis update).
    pub fn synth_tick(&mut self, sec: i64, now_ms: f64) {
        let Some(s) = self.s() else { return };
        if now_ms - self.last_bin_ms > 5_000.0 { return; }
        self.cl.insert(sec, s);
        self.last_cl_ms = now_ms;
        let cut = sec - 1200;
        while let Some((&k, _)) = self.cl.iter().next() {
            if k < cut { self.cl.remove(&k); } else { break; }
        }
    }

    /// Own 60 s average of Chainlink ticks ending at `end` (needs >= 45 points).
    pub fn cl_twap(&self, end: i64) -> Option<f64> {
        let v: Vec<f64> = self.cl.range(end - 59..=end).map(|(_, p)| *p).collect();
        if v.len() >= 45 { Some(v.iter().sum::<f64>() / v.len() as f64) } else { None }
    }

    /// Call once per second.
    pub fn tick_1s(&mut self) {
        let Some(s) = self.s() else { return };
        if let Some(l) = self.last_s {
            let d2 = ((s - l) * (s - l)).min(200.0 * 200.0);
            let a = 1.0 - 0.5f64.powf(1.0 / 60.0);
            self.var = Some(match self.var {
                None => d2,
                Some(v) => v + (d2 - v) * a,
            });
        }
        self.last_s = Some(s);
    }
}

/// P(final 60 s Chainlink TWAP over (end-60, end] > K), in cents. `t` = now in seconds (float).
pub fn fair_up(spot: &Spot, k: Option<f64>, start: i64, t: f64) -> Option<f64> {
    fair_up_scaled(spot, k, start, t, 1.0)
}

/// Same with sigma multiplied by `vmult` (L04: early in the market BTC moves ~1.5x more than the 1 s EWMA says).
pub fn fair_up_scaled(spot: &Spot, k: Option<f64>, start: i64, t: f64, vmult: f64) -> Option<f64> {
    let s = spot.s()?;
    let var = spot.var?.max(1e-4) * vmult * vmult;
    let k = k?;
    let end = start + window_s();
    let first = end - 59;
    let (mean_sum, vsum) = if t >= first as f64 {
        let locked: Vec<f64> = spot.cl.range(first..=(t as i64)).map(|(_, p)| *p).collect();
        let m = (60 - locked.len() as i64).max(0) as f64;
        (locked.iter().sum::<f64>() + m * s, m * (m + 1.0) * (2.0 * m + 1.0) / 6.0 * var)
    } else {
        let n0 = first as f64 - t;
        (60.0 * s, (3600.0 * n0 + 59.0 * 60.0 * 119.0 / 6.0) * var)
    };
    if vsum <= 1e-9 {
        return Some(if mean_sum > 60.0 * k { 100.0 } else { 0.0 });
    }
    Some(100.0 * ncdf((mean_sum - 60.0 * k) / vsum.sqrt()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spot(s: f64, var: f64) -> Spot {
        let mut sp = Spot::default();
        sp.bin = Some(s);
        sp.basis = Some(0.0);
        sp.var = Some(var);
        sp
    }

    #[test]
    fn at_the_money_is_50() {
        let sp = spot(60000.0, 4.0);
        let f = fair_up(&sp, Some(60000.0), 0, 10.0).unwrap();
        assert!((f - 50.0).abs() < 1e-9);
    }

    #[test]
    fn matches_python_reference() {
        // python: S=60010, K=60000, var=4, start=0, t=100 -> n0=141
        // vsum = (3600*141 + 59*60*119/6)*4 ; z = 600/sqrt(vsum)
        let sp = spot(60010.0, 4.0);
        let f = fair_up(&sp, Some(60000.0), 0, 100.0).unwrap();
        let vsum: f64 = (3600.0 * 141.0 + 59.0 * 60.0 * 119.0 / 6.0) * 4.0;
        let want = 100.0 * ncdf(600.0 / vsum.sqrt());
        assert!((f - want).abs() < 1e-9, "{f} vs {want}");
        assert!(f > 50.0 && f < 100.0);
    }

    #[test]
    fn lock_phase_uses_ticks() {
        let mut sp = spot(60000.0, 1.0);
        for s in 241..=299 { sp.cl.insert(s, 60100.0); } // 59 locked points well above K
        let f = fair_up(&sp, Some(60000.0), 0, 299.5).unwrap();
        assert!(f > 99.9);
        sp.cl.clear();
        let f2 = fair_up(&sp, Some(60000.0), 0, 299.5).unwrap();
        assert!((f2 - 50.0).abs() < 1e-6);
    }

    #[test]
    fn scaled_sigma_pulls_toward_50() {
        let sp = spot(60010.0, 4.0);
        let f1 = fair_up(&sp, Some(60000.0), 0, 100.0).unwrap();
        let f2 = fair_up_scaled(&sp, Some(60000.0), 0, 100.0, 1.5).unwrap();
        assert!(f2 < f1 && f2 > 50.0);
        assert!((fair_up_scaled(&sp, Some(60000.0), 0, 100.0, 1.0).unwrap() - f1).abs() < 1e-12);
    }

    #[test]
    fn ncdf_values() {
        assert!((ncdf(0.0) - 0.5).abs() < 1e-12);
        assert!((ncdf(1.0) - 0.841344746).abs() < 1e-6);
        assert!((ncdf(-2.0) - 0.022750132).abs() < 1e-6);
    }

    #[test]
    fn synthetic_ticks_follow_binance_minus_basis() {
        let mut sp = Spot::default();
        sp.synth_tick(10, 1000.0); // no Binance, no basis: nothing
        assert!(sp.cl.is_empty());
        sp.on_binance(60070.0, 1000.0);
        sp.set_basis(66.0);
        sp.synth_tick(10, 1000.0);
        assert_eq!(sp.cl.get(&10), Some(&60004.0));
        assert_eq!(sp.basis, Some(66.0));
        sp.synth_tick(20, 7000.0); // Binance silent > 5 s: no tick
        assert!(sp.cl.get(&20).is_none());
    }

    #[test]
    fn basis_and_var() {
        let mut sp = Spot::default();
        sp.on_binance(60050.0, 0.0);
        sp.on_chainlink(100, 60000.0, 0.0);
        assert_eq!(sp.basis, Some(50.0));
        assert_eq!(sp.s(), Some(60000.0));
        sp.tick_1s();
        sp.on_binance(60052.0, 0.0);
        sp.tick_1s();
        assert_eq!(sp.var, Some(4.0));
    }

    #[test]
    fn cl_twap_needs_45() {
        let mut sp = Spot::default();
        for s in 0..40 { sp.cl.insert(s, 1.0); }
        assert!(sp.cl_twap(59).is_none());
        for s in 40..60 { sp.cl.insert(s, 2.0); }
        let v = sp.cl_twap(59).unwrap();
        assert!((v - (40.0 + 40.0) / 60.0).abs() < 1e-12);
    }

    /// Reference values from research/dryrun/mm_dryrun.py fair_up (random spot, basis, sigma, strike, time, locked ticks).
    #[test]
    fn parity_with_python_dry_run() {
        fn check(bin: f64, basis: f64, var: f64, k: f64, t: f64, locked: &[(i64, f64)], want: f64) {
            let mut sp = Spot::default();
            sp.bin = Some(bin);
            sp.basis = Some(basis);
            sp.var = Some(var);
            for (s, p) in locked { sp.cl.insert(*s, *p); }
            let got = fair_up(&sp, Some(k), 1000, t).unwrap();
            assert!((got - want).abs() < 1e-9, "t={t}: rust {got} python {want}");
        }
    check(59971.813242373304, -20.949049564529886, 26.211911685074224, 60025.7019433593, 1120.0, &[], 29.363919713369498);
    check(59935.060806710346, 4.967280354201307, 36.433310494152536, 59965.58843388597, 1241.0, &[(1241,59992.037482039486)], 9.803085901801579);
    check(59934.51408213502, -4.528848651449163, 33.1606589245455, 60035.7959760566, 1120.0, &[], 7.817433598426654);
    check(60020.90014651708, 4.979814267624441, 2.943550909277546, 60033.87531069111, 1250.0, &[(1241,59966.52981881492),(1242,59955.98097797299),(1243,60004.882306263855),(1244,60007.23087324154),(1245,59952.36668549323),(1246,59962.544523214456),(1247,60025.45329188954),(1248,60014.281151180825),(1249,60003.806429589626),(1250,59995.87222390076)], 0.007501732741777012);
    check(59977.85317695113, -15.094404908547041, 7.600786608534157, 59999.60930876442, 1241.0, &[(1241,59976.029894225474)], 28.423296015578952);
    check(59974.95611039334, -3.069948574332404, 24.55388125193794, 59969.4452622604, 1120.0, &[], 55.807543955993566);
    check(59986.89965148563, 15.428455773914962, 6.503389119089938, 60035.915900685555, 1280.4, &[(1241,60055.44229000945),(1242,60006.9690903184),(1243,60038.202401084076),(1244,59982.0214065263),(1245,60035.627037098595),(1246,59951.231519530425),(1247,60023.64504813923),(1248,60027.739120156904),(1249,60009.35354768613),(1250,59993.47689207011),(1251,60046.44483506857),(1252,60052.87782799753),(1253,60013.31034521797),(1254,59966.18493297836),(1255,60028.603605551376),(1256,60050.017947141605),(1257,59959.96395389663),(1258,59973.34069569413),(1259,59991.662598130686),(1260,60024.76760513958),(1262,59985.652956030724),(1263,59949.95816335936),(1264,60019.02200123668),(1265,60039.73122738819),(1266,59973.83168667921),(1267,60004.15091547601),(1268,59978.23340173343),(1269,60043.104233904625),(1271,60028.77416973173),(1272,60044.517540138935),(1274,60007.1126089028),(1275,59987.294401917046),(1276,59988.05311566196),(1277,60058.160112090794),(1278,59953.19139660006),(1279,59952.28555172703),(1280,60004.39424255621)], 0.0);
    check(60018.19796207607, -25.78106543079062, 8.714130969760753, 60003.45379407057, 1250.0, &[(1241,59970.27093078685),(1242,59983.699612743396),(1243,60041.872431178155),(1245,59998.06015876995),(1246,59952.26251400978),(1247,59971.77082700606),(1248,59959.37263326317),(1249,60054.11826874496),(1250,59957.592304667894)], 99.88777320976074);
    }
}
