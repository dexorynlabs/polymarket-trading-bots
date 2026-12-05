//! Pure parsers for Binance / CLOB websocket messages (no I/O, unit-tested).

use crate::events::Ev;
use serde_json::Value;

pub fn fnum(v: &Value) -> Option<f64> {
    v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

pub fn items(raw: &str) -> Vec<Value> {
    match serde_json::from_str::<Value>(raw) {
        Ok(Value::Array(a)) => a,
        Ok(v @ Value::Object(_)) => vec![v],
        _ => vec![],
    }
}

fn cents(v: &Value) -> Option<u16> { fnum(v).map(|p| (p * 100.0).round() as u16) }

pub fn parse_market(it: &Value, tokens: &[String; 2]) -> Vec<Ev> {
    let mine = |a: &Value| a.as_str().map(|s| tokens.iter().any(|t| t == s)).unwrap_or(false);
    let mut out = vec![];
    match it["event_type"].as_str() {
        Some("book") if mine(&it["asset_id"]) => {
            let lv = |k: &str| -> Vec<(u16, f64)> {
                it[k].as_array().map(|a| a.iter().filter_map(|x| Some((cents(&x["price"])?, fnum(&x["size"])?))).collect()).unwrap_or_default()
            };
            out.push(Ev::Book { token: it["asset_id"].as_str().unwrap().to_string(), bids: lv("bids"), asks: lv("asks") });
        }
        Some("price_change") => {
            if let Some(a) = it["price_changes"].as_array() {
                for ch in a {
                    if !mine(&ch["asset_id"]) { continue; }
                    let (Some(px), Some(sz)) = (cents(&ch["price"]), fnum(&ch["size"])) else { continue };
                    let is_bid = ch["side"].as_str().map(|s| s.eq_ignore_ascii_case("BUY")).unwrap_or(false);
                    out.push(Ev::Level { token: ch["asset_id"].as_str().unwrap().to_string(), is_bid, px, size: sz });
                }
            }
        }
        Some("last_trade_price") if mine(&it["asset_id"]) => {
            if let (Some(p), Some(sz)) = (fnum(&it["price"]), fnum(&it["size"])) {
                out.push(Ev::Trade {
                    token: it["asset_id"].as_str().unwrap().to_string(),
                    px: (p * 10000.0).round() / 100.0,
                    size: sz,
                    taker_buy: it["side"].as_str().map(|s| s.eq_ignore_ascii_case("BUY")).unwrap_or(false),
                    tx: it["transaction_hash"].as_str().map(|s| s.to_string()),
                });
            }
        }
        _ => {}
    }
    out
}

pub fn parse_user(it: &Value) -> Option<Ev> {
    match it["event_type"].as_str()? {
        "trade" => {
            let makers = it["maker_orders"].as_array().map(|a| a.iter().filter_map(|m| {
                Some(crate::events::Maker {
                    order_id: m["order_id"].as_str()?.to_string(),
                    amount: fnum(&m["matched_amount"])?,
                    asset: m["asset_id"].as_str().unwrap_or_default().to_string(),
                    price: fnum(&m["price"]).unwrap_or(0.0),
                    owner: m["owner"].as_str().unwrap_or_default().to_string(),
                })
            }).collect()).unwrap_or_default();
            Some(Ev::UserTrade {
                trade_id: it["id"].as_str().unwrap_or_default().to_string(),
                status: it["status"].as_str().unwrap_or_default().to_uppercase(),
                makers,
            })
        }
        "order" => Some(Ev::UserOrder {
            order_id: it["id"].as_str()?.to_string(),
            size_matched: it.get("size_matched").and_then(fnum).unwrap_or(0.0),
            kind: it["type"].as_str().unwrap_or_default().to_uppercase(),
            asset: it["asset_id"].as_str().unwrap_or_default().to_string(),
            price: it.get("price").and_then(fnum).unwrap_or(0.0),
            owner: it["owner"].as_str().unwrap_or_default().to_string(),
            original_size: it.get("original_size").and_then(fnum).unwrap_or(0.0),
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_market_events() {
        let toks = ["111".to_string(), "222".to_string()];
        let b = serde_json::json!({"event_type": "book", "asset_id": "111", "bids": [{"price": "0.48", "size": "30"}], "asks": [{"price": "0.52", "size": "5.5"}]});
        match &parse_market(&b, &toks)[0] { Ev::Book { bids, asks, .. } => { assert_eq!(bids[0], (48, 30.0)); assert_eq!(asks[0], (52, 5.5)); } _ => panic!() }
        let pc = serde_json::json!({"event_type": "price_change", "price_changes": [{"asset_id": "222", "price": "0.47", "size": "0", "side": "BUY"}, {"asset_id": "999", "price": "0.1", "size": "1", "side": "BUY"}]});
        let e = parse_market(&pc, &toks);
        assert_eq!(e.len(), 1);
        match &e[0] { Ev::Level { is_bid, px, size, .. } => { assert!(*is_bid); assert_eq!(*px, 47); assert_eq!(*size, 0.0); } _ => panic!() }
        let tr = serde_json::json!({"event_type": "last_trade_price", "asset_id": "111", "price": "0.995", "size": "12", "side": "SELL", "transaction_hash": "0xab"});
        match &parse_market(&tr, &toks)[0] { Ev::Trade { px, taker_buy, .. } => { assert!((px - 99.5).abs() < 1e-9); assert!(!taker_buy); } _ => panic!() }
    }

    #[test]
    fn parses_user_events() {
        let t = serde_json::json!({"event_type": "trade", "id": "t1", "status": "MATCHED", "maker_orders": [{"order_id": "0xo1", "matched_amount": "7.5", "price": "0.55", "asset_id": "111", "owner": "key-1"}]});
        match parse_user(&t).unwrap() { Ev::UserTrade { makers, status, .. } => {
            assert_eq!((makers[0].order_id.as_str(), makers[0].amount, makers[0].asset.as_str(), makers[0].owner.as_str()), ("0xo1", 7.5, "111", "key-1"));
            assert!((makers[0].price - 0.55).abs() < 1e-9);
            assert_eq!(status, "MATCHED");
        } _ => panic!() }
        let o = serde_json::json!({"event_type": "order", "id": "0xo1", "size_matched": "10", "type": "UPDATE", "asset_id": "111", "price": "0.55", "owner": "key-1", "original_size": "10"});
        match parse_user(&o).unwrap() { Ev::UserOrder { size_matched, kind, asset, owner, original_size, .. } => {
            assert_eq!(size_matched, 10.0); assert_eq!(kind, "UPDATE"); assert_eq!(asset, "111"); assert_eq!(owner, "key-1"); assert_eq!(original_size, 10.0);
        } _ => panic!() }
    }
}
