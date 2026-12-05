//! Settings from environment / .env. Paper mode unless MODE=live.

use crate::paper::Latency;
use crate::strategy::Params;

#[derive(Clone, Debug, PartialEq)]
pub enum Mode { Paper, Live, Selftest, Probe }

#[derive(Clone)]
pub struct Config {
    pub mode: Mode,
    pub private_key: String,
    pub funder: String,
    pub signer: String,
    /// address of POLYGON_PRIVATE_KEY (derived)
    pub key_address: String,
    pub signature_type: u8,
    pub api_key: String,
    pub api_secret: String,
    pub api_passphrase: String,
    pub params: Params,
    pub paper_latency: Latency,
    /// live + paper: at most this many order/cancel requests of ours in flight (cancels may exceed it)
    pub max_inflight: usize,
    /// send both sides' orders / cancels in one request (POST /orders, DELETE /orders)
    pub batch: bool,
    /// probe: minutes to run, concurrency levels
    pub probe_minutes: f64,
    pub probe_levels: Vec<usize>,
    pub hours: f64,
    pub max_daily_loss_usd: f64,
    pub max_window_cost_usd: f64,
    pub min_free_usd: f64,
    pub reprice_min_ms: f64,
    pub bin_requote_ms: f64,
    pub k_fallback_s: f64,
    /// live: cancel-on-disconnect heartbeat (server cancels all orders of this API key ~10 s after the bot dies)
    pub heartbeat: bool,
    /// selftest: also check that a post-only BUY at the ask is rejected
    pub selftest_cross: bool,
    pub stale_binance_ms: f64,
    pub stale_chainlink_ms: f64,
    pub log_dir: String,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("mode", &self.mode)
            .field("funder", &self.funder)
            .field("signature_type", &self.signature_type)
            .field("params", &self.params)
            .field("paper_latency", &self.paper_latency)
            .field("max_inflight", &self.max_inflight)
            .field("batch", &self.batch)
            .field("hours", &self.hours)
            .field("max_daily_loss_usd", &self.max_daily_loss_usd)
            .field("max_window_cost_usd", &self.max_window_cost_usd)
            .field("min_free_usd", &self.min_free_usd)
            .field("reprice_min_ms", &self.reprice_min_ms)
            .field("bin_requote_ms", &self.bin_requote_ms)
            .field("log_dir", &self.log_dir)
            .finish() // secrets never printed
    }
}

/// Env value with any trailing " # comment" removed (systemd EnvironmentFile keeps inline comments).
fn s(k: &str) -> String {
    let v = std::env::var(k).unwrap_or_default();
    let v = match v.find(" #").or_else(|| v.find("	#")) { Some(i) => v[..i].to_string(), None => v };
    v.trim().trim_matches('"').to_string()
}
/// Numeric setting; a present but unparsable value is a hard error, not a silent default.
fn f(k: &str, d: f64) -> f64 {
    let v = s(k);
    if v.is_empty() { return d; }
    v.parse().unwrap_or_else(|_| crate::die(2, format!("config error: {k}={v} is not a number")))
}

/// Strategy setting: read from the environment in the normal build; fixed to the tested value in the client
/// build, so a client's .env can neither read nor change the strategy.
fn t(k: &str, d: f64) -> f64 {
    if cfg!(feature = "client") { d } else { f(k, d) }
}

/// Credential: plaintext as-is, or an `enc1.` value decrypted with the passphrase (asked once).
/// Sealed values are only opened when the mode needs them (not in paper mode).
fn secret(k: &str, needed: bool) -> String {
    let v = s(k);
    if !crate::secret::is_sealed(&v) { return v; }
    if !needed { return String::new(); }
    match crate::secret::reveal(&v) {
        Ok(p) => p,
        Err(e) => crate::die(2, format!("{k}: {e}")),
    }
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let mode = match s("MODE").to_lowercase().as_str() {
            "live" => Mode::Live,
            "selftest" => Mode::Selftest,
            "probe" => Mode::Probe,
            "" | "paper" | "dry" => Mode::Paper,
            m => return Err(format!("MODE must be paper, selftest, probe or live (for real trading use MODE=live), got MODE={m}")),
        };
        crate::fair::set_market(&s("MARKET"))?;
        let d = Params::default();
        let params = Params {
            h: t("QUOTE_H_CENTS", d.h),
            k: t("SKEW_K_CENTS", d.k),
            cap: t("NET_CAP_SHARES", d.cap),
            size: f("ORDER_SIZE_SHARES", d.size),
            stop_s: t("STOP_BEFORE_CLOSE_S", d.stop_s),
            start_s: t("START_QUOTE_S", d.start_s),
            thr: t("REPRICE_THR_CENTS", d.thr),
            warmup_s: t("WARMUP_S", d.warmup_s),
            zone_lo: t("ZONE_LO_CENTS", d.zone_lo),
            zone_hi: t("ZONE_HI_CENTS", d.zone_hi),
            wbs: t("BS_WEIGHT", d.wbs),
            beta: t("LEAD_BETA", d.beta),
            lead_cap: t("LEAD_CAP_CENTS", d.lead_cap),
            vol_early: t("VOL_EARLY_MULT", d.vol_early),
            fill_pause_s: t("FILL_PAUSE_S", d.fill_pause_s),
            pull_usd: t("PULL_USD", d.pull_usd),
            pull_ms: t("PULL_WINDOW_MS", d.pull_ms),
            pull_pause_ms: t("PULL_PAUSE_MS", d.pull_pause_ms),
        };
        let need = mode != Mode::Paper;
        let c = Config {
            mode,
            private_key: secret("POLYGON_PRIVATE_KEY", need),
            funder: s("POLYMARKET_FUNDER"),
            signer: s("POLYMARKET_SIGNER"),
            key_address: String::new(),
            signature_type: f("POLYMARKET_SIGNATURE_TYPE", 0.0) as u8,
            api_key: secret("CLOB_API_KEY", need),
            api_secret: secret("CLOB_API_SECRET", need),
            api_passphrase: secret("CLOB_API_PASSPHRASE", need),
            params,
            paper_latency: Latency::parse(&s("PAPER_LATENCY")).map_err(|e| e.to_string())?,
            max_inflight: t("MAX_INFLIGHT", 2.0).max(1.0) as usize,
            batch: s("BATCH") != "0",
            probe_minutes: f("PROBE_MINUTES", 10.0),
            probe_levels: {
                let v = s("PROBE_LEVELS");
                let v = if v.is_empty() { "1,3,6,10".to_string() } else { v };
                v.split(',').map(|x| x.trim().parse::<usize>().map_err(|_| format!("PROBE_LEVELS={v}: use e.g. 1,3,6,10"))).collect::<Result<Vec<_>, _>>()?
            },
            hours: f("RUN_HOURS", 24.0),
            max_daily_loss_usd: f("MAX_DAILY_LOSS_USD", 150.0),
            max_window_cost_usd: f("MAX_WINDOW_COST_USD", 700.0),
            min_free_usd: f("MIN_FREE_USD", 800.0),
            reprice_min_ms: t("REPRICE_MIN_MS", 50.0),
            bin_requote_ms: t("BIN_REQUOTE_MS", 50.0),
            k_fallback_s: t("K_FALLBACK_S", 6.0),
            heartbeat: s("HEARTBEAT") != "0",
            selftest_cross: s("SELFTEST_CHECK_POST_ONLY") == "1",
            stale_binance_ms: t("STALE_BINANCE_MS", 3000.0),
            stale_chainlink_ms: t("STALE_CHAINLINK_MS", 6000.0),
            log_dir: { let v = s("LOG_DIR"); if v.is_empty() { "logs".into() } else { v } },
        };
        let mut c = c;
        crate::secret::forget_passphrase(); // only needed to open the enc1. values above
        if !c.private_key.is_empty() {
            let k = c.private_key.strip_prefix("0x").unwrap_or(&c.private_key);
            let sg: alloy_signer_local::PrivateKeySigner = k.parse().map_err(|_| "POLYGON_PRIVATE_KEY is not a valid key".to_string())?;
            c.key_address = format!("{}", sg.address());
        }
        if c.mode != Mode::Paper {
            for (k, v) in [("POLYGON_PRIVATE_KEY", &c.private_key), ("POLYMARKET_FUNDER", &c.funder), ("CLOB_API_KEY", &c.api_key),
                           ("CLOB_API_SECRET", &c.api_secret), ("CLOB_API_PASSPHRASE", &c.api_passphrase)] {
                if v.is_empty() { return Err(format!("MODE=live needs {k}")); }
            }
            if c.params.size < 5.0 { return Err("ORDER_SIZE_SHARES must be >= 5 (Polymarket minimum)".into()); }
        }
        Ok(c)
    }

    /// signature_type for balance queries: 0 means auto (EOA if funder == key address, else Safe = 2), same rule as order signing.
    pub fn effective_signature_type(&self) -> u8 {
        if self.signature_type != 0 { return self.signature_type; }
        if !self.key_address.is_empty() && !self.key_address.eq_ignore_ascii_case(&self.funder) { 2 } else { 0 }
    }
}
