//! Polymarket CLOB: L2 auth (auth.rs), V2 EIP-712 orders (order.rs, from 5min-MM-Rebate-hunting), REST calls below.

pub mod auth;
pub mod order;

use crate::config::Config;
use serde_json::Value;
use std::time::Duration;

pub const CLOB_API: &str = "https://clob.polymarket.com";

#[derive(Clone)]
pub struct Clob {
    http: reqwest::Client,
    cfg: Config,
}

impl Clob {
    pub fn new(cfg: Config) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .tcp_nodelay(true)
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(16)
            .build()
            .expect("http client");
        Clob { http, cfg }
    }

    fn l2_address(&self) -> &str {
        if !self.cfg.signer.is_empty() { &self.cfg.signer } else { &self.cfg.funder }
    }

    fn headers(&self, method: &str, path: &str, body: &str) -> Vec<(String, String)> {
        auth::l2_headers(&self.cfg.api_key, &self.cfg.api_secret, &self.cfg.api_passphrase, self.l2_address(), method, path, body)
    }

    async fn send(&self, method: reqwest::Method, path: &str, sign_path: &str, body: Option<String>) -> Result<Value, String> {
        let b = body.clone().unwrap_or_default();
        let mut req = self.http.request(method.clone(), format!("{CLOB_API}{path}"));
        for (k, v) in self.headers(method.as_str(), sign_path, &b) {
            req = req.header(k, v);
        }
        if let Some(b) = body {
            req = req.header("Content-Type", "application/json").body(b);
        }
        let resp = req.send().await.map_err(|e| format!("http: {e}"))?;
        let st = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !st.is_success() {
            return Err(format!("{st}: {text}"));
        }
        serde_json::from_str(&text).map_err(|e| format!("parse {e}: {text}"))
    }

    /// Sign + post a GTC BUY. `post_only` makes the CLOB reject it instead of crossing the spread.
    pub async fn place_buy(&self, token_id: &str, price_cents: u16, size: f64) -> Result<String, String> {
        let body = order::sign_limit_order(
            &self.cfg.private_key, &self.cfg.funder, token_id, price_cents, size, true,
            &self.cfg.api_key, "GTC", self.cfg.signature_type, true,
        )?;
        let body = serde_json::to_string(&body).unwrap();
        let v = self.send(reqwest::Method::POST, "/order", "/order", Some(body)).await?;
        if v.get("success").and_then(|x| x.as_bool()) == Some(false) {
            return Err(format!("rejected: {v}"));
        }
        let id = v.get("orderID").or_else(|| v.get("orderId")).and_then(|x| x.as_str()).unwrap_or_default();
        if id.is_empty() {
            return Err(format!("no orderID: {v}"));
        }
        Ok(id.to_string())
    }

    /// Several post-only GTC BUYs in one request (POST /orders). Outer Err = the request failed as a whole;
    /// otherwise one result per order, in order.
    pub async fn place_batch(&self, orders: &[(String, u16, f64)]) -> Result<Vec<Result<String, String>>, String> {
        let mut bodies = Vec::with_capacity(orders.len());
        for (token, price, size) in orders {
            bodies.push(order::sign_limit_order(
                &self.cfg.private_key, &self.cfg.funder, token, *price, *size, true,
                &self.cfg.api_key, "GTC", self.cfg.signature_type, true,
            )?);
        }
        let body = serde_json::Value::Array(bodies).to_string();
        let v = self.send(reqwest::Method::POST, "/orders", "/orders", Some(body)).await?;
        let arr = v.as_array().cloned().unwrap_or_default();
        if arr.len() != orders.len() { return Err(format!("batch answer has {} results for {} orders: {v}", arr.len(), orders.len())); }
        Ok(arr.iter().map(|r| {
            let id = r.get("orderID").or_else(|| r.get("orderId")).and_then(|x| x.as_str()).unwrap_or_default();
            let ok = r.get("success").and_then(|x| x.as_bool()).unwrap_or(!id.is_empty());
            if ok && !id.is_empty() { Ok(id.to_string()) } else {
                let msg = r.get("errorMsg").or_else(|| r.get("error")).and_then(|x| x.as_str()).unwrap_or_default();
                Err(format!("400 Bad Request: {}", if msg.is_empty() { r.to_string() } else { format!("{{\"error\":\"{msg}\"}}") }))
            }
        }).collect())
    }

    /// Cancel several orders in one request (DELETE /orders). Returns the ids Polymarket says it cancelled.
    pub async fn cancel_batch(&self, ids: &[String]) -> Result<Vec<String>, String> {
        let body = serde_json::to_string(ids).unwrap();
        let v = self.send(reqwest::Method::DELETE, "/orders", "/orders", Some(body)).await?;
        Ok(v.get("canceled").and_then(|x| x.as_array()).map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default())
    }

    pub async fn cancel(&self, order_id: &str) -> Result<(), String> {
        let body = serde_json::json!({ "orderID": order_id }).to_string();
        self.send(reqwest::Method::DELETE, "/order", "/order", Some(body)).await.map(|_| ())
    }

    pub async fn cancel_market(&self, condition_id: &str) -> Result<(), String> {
        let body = serde_json::json!({ "market": condition_id }).to_string();
        self.send(reqwest::Method::DELETE, "/cancel-market-orders", "/cancel-market-orders", Some(body)).await.map(|_| ())
    }

    pub async fn cancel_all(&self) -> Result<(), String> {
        self.send(reqwest::Method::DELETE, "/cancel-all", "/cancel-all", None).await.map(|_| ())
    }

    /// Free collateral (USDC/pUSD) in dollars.
    pub async fn balance_usd(&self) -> Result<f64, String> {
        let st = self.cfg.effective_signature_type();
        let path = format!("/balance-allowance?asset_type=COLLATERAL&signature_type={st}");
        let v = self.send(reqwest::Method::GET, &path, "/balance-allowance", None).await?;
        let raw = v.get("balance").and_then(|x| x.as_str().map(|s| s.to_string()).or_else(|| x.as_f64().map(|f| f.to_string())))
            .ok_or_else(|| format!("no balance: {v}"))?;
        let x = raw.parse::<f64>().map_err(|e| format!("balance parse {e}"))?;
        // collateral has 6 decimals; the docs' example shows 18, so treat absurd values as 18-decimal
        Ok(if x / 1e6 > 1e9 { x / 1e18 } else { x / 1e6 })
    }

    /// Raw balance response (for the selftest printout).
    pub async fn balance_raw(&self) -> Result<Value, String> {
        let st = self.cfg.effective_signature_type();
        let path = format!("/balance-allowance?asset_type=COLLATERAL&signature_type={st}");
        self.send(reqwest::Method::GET, &path, "/balance-allowance", None).await
    }

    /// Cancel-on-disconnect heartbeat (POST /v1/heartbeats). Returns the id to send next time.
    /// Once accepted, the CLOB cancels ALL open orders of this API key if no heartbeat arrives for ~10 s.
    pub async fn heartbeat(&self, id: &str) -> Result<String, String> {
        let body = serde_json::json!({ "heartbeat_id": id }).to_string();
        match self.send(reqwest::Method::POST, "/v1/heartbeats", "/v1/heartbeats", Some(body)).await {
            Ok(v) => Ok(v.get("heartbeat_id").and_then(|x| x.as_str()).unwrap_or(id).to_string()),
            Err(e) => {
                // 400 "Invalid Heartbeat ID" carries the expected id
                if let Some(i) = e.find('{') {
                    if let Ok(v) = serde_json::from_str::<Value>(&e[i..]) {
                        if let Some(h) = v.get("heartbeat_id").and_then(|x| x.as_str()) { return Err(format!("resync:{h}")); }
                    }
                }
                Err(e)
            }
        }
    }
}
