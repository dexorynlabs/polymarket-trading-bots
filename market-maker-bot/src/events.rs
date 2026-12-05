//! Everything the engine reacts to.

pub enum Ev {
    Bin(f64),
    Chainlink(i64, f64),
    Twap(i64, f64),
    /// Binance - Chainlink offset measured at a window start (keyless Chainlink estimate)
    Basis(f64),
    Book { token: String, bids: Vec<(u16, f64)>, asks: Vec<(u16, f64)> },
    Level { token: String, is_bid: bool, px: u16, size: f64 },
    Trade { token: String, px: f64, size: f64, taker_buy: bool, tx: Option<String> },
    Tick,
    /// Next window found (sent ~3 s before it opens).
    Prepare { start: i64, up: String, down: String, condition_id: String, blocked: Option<String> },
    Open(i64),
    Close(i64),
    Settled { start: i64, up_won: Option<bool> },
    Balance(Result<f64, String>),
    Placed { seq: u64, res: Result<String, String>, ms: f64 },
    Cancelled { seq: u64, res: Result<(), String> },
    UserWs(bool),
    /// one REST request of ours finished: governor bookkeeping + latency log.
    /// `inflight` = our requests already in flight when it was sent, `n` = orders in it
    ReqDone { kind: &'static str, ms: f64, inflight: usize, n: usize, ok: bool },
    /// POST /orders or DELETE /orders is not available: send one order per request from now on
    NoBatch(String),
    UserTrade { trade_id: String, status: String, makers: Vec<Maker> },
    UserOrder { order_id: String, size_matched: f64, kind: String, asset: String, price: f64, owner: String, original_size: f64 },
    Shutdown,
}

/// One maker order inside a user-channel trade (ours or another user's: `owner` is the maker's API key).
#[derive(Debug, Clone, PartialEq)]
pub struct Maker {
    pub order_id: String,
    pub amount: f64,
    pub asset: String,
    pub price: f64,
    pub owner: String,
}
