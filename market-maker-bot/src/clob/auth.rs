use base64::Engine;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};

type HmacSha256 = Hmac<Sha256>;

/// Decode the API secret (URL-safe base64, flexible padding)
fn decode_secret(secret: &str) -> Vec<u8> {
    // Try URL-safe first, then standard
    let padded = match secret.len() % 4 {
        2 => format!("{}==", secret),
        3 => format!("{}=", secret),
        _ => secret.to_string(),
    };
    base64::engine::general_purpose::URL_SAFE
        .decode(&padded)
        .or_else(|_| base64::engine::general_purpose::STANDARD.decode(&padded))
        .unwrap_or_else(|_| secret.as_bytes().to_vec())
}

fn timestamp_sec() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        .to_string()
}

fn sign(secret: &[u8], message: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC key");
    mac.update(message.as_bytes());
    base64::engine::general_purpose::URL_SAFE.encode(mac.finalize().into_bytes())
}

/// L1 auth headers (for reads: GET orderbook, GET order status)
pub fn l1_headers(
    api_key: &str,
    api_secret: &str,
    passphrase: &str,
    method: &str,
    path: &str,
    body: &str,
) -> Vec<(String, String)> {
    let ts = timestamp_sec();
    let decoded = decode_secret(api_secret);
    let msg = format!("{}{}{}{}", ts, method.to_uppercase(), path, body);
    let sig = sign(&decoded, &msg);

    vec![
        ("POLY_API_KEY".into(), api_key.into()),
        ("POLY_SIGNATURE".into(), sig),
        ("POLY_TIMESTAMP".into(), ts),
        ("POLY_PASSPHRASE".into(), passphrase.into()),
    ]
}

/// L2 auth headers (for writes: POST order, DELETE cancel)
pub fn l2_headers(
    api_key: &str,
    api_secret: &str,
    passphrase: &str,
    address: &str,
    method: &str,
    path: &str,
    body: &str,
) -> Vec<(String, String)> {
    let mut headers = l1_headers(api_key, api_secret, passphrase, method, path, body);
    headers.push(("POLY_ADDRESS".into(), address.into()));
    headers
}
