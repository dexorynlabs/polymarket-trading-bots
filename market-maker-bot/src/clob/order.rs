//! EIP-712 order signing for Polymarket CTF Exchange V2.
//!
//! V2 changes vs V1:
//!   - Contract: 0x4bFb… → 0xE111… (standard markets)
//!   - Domain version: "1" → "2"
//!   - Order struct: dropped taker, expiration, nonce, feeRateBps;
//!     added timestamp (ms), metadata (bytes32), builder (bytes32).
//!   - Fees collected at match time by protocol — not in signed order.
//!
//! Signature types:
//!   - 0 (EOA):             plain ECDSA over order hash; signer == maker (EOA)
//!   - 2 (POLY_GNOSIS_SAFE): plain ECDSA; signer (EOA) != maker (Safe contract)
//!   - 3 (POLY_1271):       ERC-7739-wrapped ECDSA for deposit wallets;
//!                          maker == signer == deposit wallet; ~636 hex char wire sig

use alloy_primitives::{Address, FixedBytes, U256, keccak256};
use alloy_signer::SignerSync;
use alloy_signer_local::PrivateKeySigner;
use alloy_sol_types::{SolStruct, sol};
use std::time::{SystemTime, UNIX_EPOCH};

/// CTF Exchange V2 — standard markets (Polygon)
const CTF_EXCHANGE: &str = "0xE111180000d2663C0091e4f400237545B87B996B";
/// Polymarket Protocol V2 exchange (ExchangeV3, domain version "3") for markets Gamma marks "version": "v2"
/// (BTC 5m since 2026-12-01 19:00 UTC). Same Order struct, same POST /order body.
const EXCHANGE_V3: &str = "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa";

/// Token ids of Protocol V2 markets (filled by market discovery); orders for these sign for ExchangeV3.
static V3_TOKENS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

pub fn mark_v3_token(token_id: &str) {
    let mut v = V3_TOKENS.lock().unwrap();
    if !v.iter().any(|t| t == token_id) {
        v.push(token_id.to_string());
        let n = v.len();
        if n > 200 { v.drain(..n - 200); }
    }
}

fn is_v3_token(token_id: &str) -> bool {
    V3_TOKENS.lock().unwrap().iter().any(|t| t == token_id)
}

/// (domain version, exchange address) to sign for
fn exchange_for(v3: bool) -> (&'static str, &'static str) {
    if v3 { ("3", EXCHANGE_V3) } else { ("2", CTF_EXCHANGE) }
}

/// Polygon chain ID
const CHAIN_ID: u64 = 137;
/// pUSD / USDC = 6 decimals
const TOKEN_DECIMALS: u64 = 1_000_000;

const BUY: u8 = 0;
#[allow(dead_code)]
const SELL: u8 = 1;
const EOA: u8 = 0;
const POLY_PROXY: u8 = 1;
const POLY_GNOSIS_SAFE: u8 = 2;
const POLY_1271: u8 = 3;

// V2 Order type — field order must match the contract's EIP-712 type hash exactly.
sol! {
    #[derive(Debug)]
    struct Order {
        uint256 salt;
        address maker;
        address signer;
        uint256 tokenId;
        uint256 makerAmount;
        uint256 takerAmount;
        uint8 side;
        uint8 signatureType;
        uint256 timestamp;
        bytes32 metadata;
        bytes32 builder;
    }
}

fn domain_separator(v3: bool) -> alloy_sol_types::Eip712Domain {
    let (ver, ex) = exchange_for(v3);
    let contract_addr: Address = ex.parse().expect("invalid exchange address");
    alloy_sol_types::Eip712Domain {
        name: Some("Polymarket CTF Exchange".into()),
        version: Some(ver.into()),
        chain_id: Some(U256::from(CHAIN_ID)),
        verifying_contract: Some(contract_addr),
        salt: None,
    }
}

fn to_token_decimals(x: f64) -> u64 {
    (x * TOKEN_DECIMALS as f64).round() as u64
}

fn round_to(x: f64, decimals: u32) -> f64 {
    let factor = 10f64.powi(decimals as i32);
    (x * factor).round() / factor
}

fn round_down(x: f64, decimals: u32) -> f64 {
    let factor = 10f64.powi(decimals as i32);
    (x * factor).floor() / factor
}

fn get_order_amounts(side: u8, size: f64, price: f64, is_market: bool) -> (u8, u64, u64) {
    if side == BUY {
        if is_market {
            // FAK/FOK market buy: maker (USDC) max 2 dec, taker (shares) max 4 dec
            let taker_amt = round_down(size, 4);
            let maker_amt = round_to(taker_amt * price, 2);
            (BUY, to_token_decimals(maker_amt), to_token_decimals(taker_amt))
        } else {
            // GTC limit buy: taker (shares) max 2 dec, maker (USDC) max 4 dec
            let taker_amt = round_down(size, 2);
            let maker_amt = round_to(taker_amt * price, 4);
            (BUY, to_token_decimals(maker_amt), to_token_decimals(taker_amt))
        }
    } else {
        let maker_amt = round_down(size, 2);
        let taker_amt = round_to(maker_amt * price, 4);
        (SELL, to_token_decimals(maker_amt), to_token_decimals(taker_amt))
    }
}

// ── ERC-7739 helpers (deposit wallet / POLY_1271) ────────────────────────────

/// Compute the CTF Exchange V2 domain separator.
/// This is the "APP_DOMAIN_SEPARATOR" referenced in ERC-7739 — i.e. the hash of
/// the *application's* EIP-712 domain, not the deposit wallet's domain.
fn ctf_exchange_domain_separator(v3: bool) -> FixedBytes<32> {
    let (ver, ex) = exchange_for(v3);
    // EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)
    let domain_typehash = keccak256(
        b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)",
    );
    let name_hash    = keccak256(b"Polymarket CTF Exchange");
    let version_hash = keccak256(ver.as_bytes());
    let contract: Address = ex.parse().expect("invalid exchange address");

    // ABI-encode: 5 slots × 32 bytes = 160 bytes
    // [  0.. 32] domain_typehash
    // [ 32.. 64] name_hash
    // [ 64.. 96] version_hash
    // [ 96..128] chainId = 137, big-endian uint256 (0x89 in byte 127)
    // [128..160] address, left-padded (zeros at 128–139, addr bytes at 140–159)
    let mut buf = [0u8; 160];
    buf[0..32].copy_from_slice(domain_typehash.as_slice());
    buf[32..64].copy_from_slice(name_hash.as_slice());
    buf[64..96].copy_from_slice(version_hash.as_slice());
    buf[127] = 137u8; // chain ID 137 = 0x89 in the last byte of the 32-byte slot
    buf[140..160].copy_from_slice(contract.as_slice());

    keccak256(&buf)
}

/// Compute the ERC-7739 final signing hash — what the owner EOA signs with ECDSA.
///
/// Formula (from ERC-7739 spec):
///   finalHash = keccak256(0x1901
///                 ‖ APP_DOMAIN_SEPARATOR          (CTF Exchange V2)
///                 ‖ hashStruct(TypedDataSign{
///                       contents        = hashStruct(Order),
///                       name            = keccak256("DepositWallet"),
///                       version         = keccak256("1"),
///                       chainId         = 137,
///                       verifyingContract = depositWallet,
///                       salt            = bytes32(0),
///                   }))
fn erc7739_signing_hash(
    order_struct_hash: FixedBytes<32>, // hashStruct(Order) — the "contents"
    deposit_wallet: Address,           // the deposit wallet (EIP-712 verifying contract)
    app_domain_sep: FixedBytes<32>,    // CTF Exchange V2 domain separator
    contents_type: &str,               // full Order type string from alloy
) -> FixedBytes<32> {
    // contentsName = everything before first "(" → "Order"
    // typedDataSignTypehash = keccak256("TypedDataSign(Order contents,...)" + contentsType)
    let type_string = format!(
        "TypedDataSign(Order contents,string name,string version,uint256 chainId,address verifyingContract,bytes32 salt){}",
        contents_type
    );
    let typeddata_typehash = keccak256(type_string.as_bytes());

    let name_hash    = keccak256(b"DepositWallet");
    let version_hash = keccak256(b"1");
    let zero_salt    = FixedBytes::<32>::ZERO;

    // abi.encode(typedDataSignTypehash, contents, name_hash, version_hash, chainId, verifyingContract, salt)
    // 7 slots × 32 bytes = 224 bytes
    // [  0.. 32] typeddata_typehash
    // [ 32.. 64] order_struct_hash  (contents)
    // [ 64.. 96] name_hash
    // [ 96..128] version_hash
    // [128..160] chainId = 137  (0x89 in byte 159)
    // [160..192] verifyingContract — 12 zeros at [160..172], 20 addr bytes at [172..192]
    // [192..224] salt = bytes32(0)
    let mut struct_buf = [0u8; 224];
    struct_buf[0..32].copy_from_slice(typeddata_typehash.as_slice());
    struct_buf[32..64].copy_from_slice(order_struct_hash.as_slice());
    struct_buf[64..96].copy_from_slice(name_hash.as_slice());
    struct_buf[96..128].copy_from_slice(version_hash.as_slice());
    struct_buf[159] = 137u8; // chainId 137 in last byte of 32-byte slot
    struct_buf[172..192].copy_from_slice(deposit_wallet.as_slice());
    struct_buf[192..224].copy_from_slice(zero_salt.as_slice());

    let typed_data_struct_hash = keccak256(&struct_buf);

    // keccak256(0x1901 ‖ APP_DOMAIN_SEPARATOR ‖ TypedDataSign struct hash)
    let mut final_buf = [0u8; 66];
    final_buf[0] = 0x19;
    final_buf[1] = 0x01;
    final_buf[2..34].copy_from_slice(app_domain_sep.as_slice());
    final_buf[34..66].copy_from_slice(typed_data_struct_hash.as_slice());

    keccak256(&final_buf)
}

/// Build the ERC-7739 wire signature bytes that go in the CLOB order JSON.
///
/// Layout (ERC-7739 TypedDataSign, implicit mode):
///   originalSignature (65 bytes)
///   ‖ APP_DOMAIN_SEPARATOR   (32 bytes)
///   ‖ contents               (32 bytes  — hashStruct(Order))
///   ‖ contentsDescription    (variable  — full Order type string)
///   ‖ uint16(len)            (2 bytes BE — length of contentsDescription)
///
/// Total for Polymarket's Order type: 65+32+32+186+2 = 317 bytes → "0x" + 634 hex = 636 chars.
fn wrap_erc7739_signature(
    ecdsa_sig: &[u8],                  // 65-byte raw ECDSA sig (over the ERC-7739 final hash)
    app_domain_sep: FixedBytes<32>,    // CTF Exchange V2 domain separator
    order_struct_hash: FixedBytes<32>, // hashStruct(Order) = contents
    contents_type: &str,               // "Order(uint256 salt,...)"
) -> Vec<u8> {
    let desc = contents_type.as_bytes();
    let desc_len = desc.len() as u16;

    let mut buf = Vec::with_capacity(65 + 32 + 32 + desc.len() + 2);
    buf.extend_from_slice(ecdsa_sig);                        // 65 bytes
    buf.extend_from_slice(app_domain_sep.as_slice());        // 32 bytes
    buf.extend_from_slice(order_struct_hash.as_slice());     // 32 bytes
    buf.extend_from_slice(desc);                             // variable
    buf.extend_from_slice(&desc_len.to_be_bytes());          // 2 bytes big-endian
    buf
}

// ─────────────────────────────────────────────────────────────────────────────

/// Build and sign a V2 limit order for Polymarket.
/// `order_type` is passed through to the CLOB API body ("GTC", "FAK", "FOK").
/// Returns JSON body ready to POST to /order.
///
/// `timestamp` (ms) is embedded at call time — it identifies the order uniquely
/// per address and is NOT an expiration (per V2 migration guide).
/// `signature_type`:
///   - `0`            → auto-detect: EOA if funder == signer, POLY_GNOSIS_SAFE if funder != signer
///   - `2`            → force POLY_GNOSIS_SAFE
///   - `3` (POLY_1271) → deposit wallet; maker == signer == funder; ERC-7739 wire sig
pub fn sign_limit_order(
    private_key: &str,
    funder: &str,
    token_id: &str,
    price_cents: u16,
    size_f64: f64,
    is_buy: bool,
    api_key: &str,
    order_type: &str,
    signature_type: u8,
    post_only: bool,
) -> Result<serde_json::Value, String> {
    let key_hex = private_key.strip_prefix("0x").unwrap_or(private_key);
    let signer: PrivateKeySigner = key_hex.parse().map_err(|e| format!("Invalid key: {e}"))?;
    let signer_address = signer.address();

    let maker_address: Address = funder.parse().map_err(|e| format!("Invalid funder: {e}"))?;

    let price = price_cents as f64 / 100.0;
    let side = if is_buy { BUY } else { SELL };
    let is_market = order_type == "FAK" || order_type == "FOK";
    let (order_side, maker_amount, taker_amount) = get_order_amounts(side, size_f64, price, is_market);

    // u32 salt avoids JSON float precision loss
    let salt: u64 = rand::random::<u32>() as u64;

    // Determine sig type and which addresses go in the Order struct fields.
    // For POLY_1271: maker = signer = deposit wallet (= funder); EOA is only the key holder.
    // For GNOSIS_SAFE / EOA: original behaviour.
    let (sig_type, order_maker, order_signer) = match signature_type {
        POLY_1271 => (POLY_1271, maker_address, maker_address),
        POLY_GNOSIS_SAFE => (POLY_GNOSIS_SAFE, maker_address, signer_address),
        // Polymarket proxy wallet (email / Magic login): maker = proxy, signer = key address
        POLY_PROXY => (POLY_PROXY, maker_address, signer_address),
        _ => {
            // Auto-detect legacy behaviour
            if maker_address != signer_address {
                (POLY_GNOSIS_SAFE, maker_address, signer_address)
            } else {
                (EOA, maker_address, signer_address)
            }
        }
    };

    let token_id_u256 = U256::from_str_radix(token_id, 10)
        .map_err(|e| format!("Invalid token_id: {e}"))?;

    // V2: timestamp in ms replaces nonce for per-address order uniqueness
    let timestamp_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;

    // metadata and builder are zero unless enrolled in the builder program
    let zero32: FixedBytes<32> = FixedBytes::ZERO;

    let order = Order {
        salt: U256::from(salt),
        maker: order_maker,
        signer: order_signer,
        tokenId: token_id_u256,
        makerAmount: U256::from(maker_amount),
        takerAmount: U256::from(taker_amount),
        side: order_side,
        signatureType: sig_type,
        timestamp: U256::from(timestamp_ms),
        metadata: zero32,
        builder: zero32,
    };

    let v3 = is_v3_token(token_id);
    let domain = domain_separator(v3);

    let sig_hex = if sig_type == POLY_1271 {
        // ERC-7739 path for deposit wallets.
        // 1. Get the order struct hash (hashStruct(Order)) and canonical type string.
        let order_struct_hash = order.eip712_hash_struct();
        let contents_type_cow = Order::eip712_encode_type();
        let contents_type: &str = contents_type_cow.as_ref();

        // 2. Compute the CTF Exchange V2 domain separator (APP_DOMAIN_SEPARATOR).
        let app_domain_sep = ctf_exchange_domain_separator(v3);

        // 3. Build the ERC-7739 final hash and sign it with the owner EOA key.
        let final_hash = erc7739_signing_hash(
            order_struct_hash,
            maker_address, // deposit wallet == funder
            app_domain_sep,
            contents_type,
        );
        let inner_sig = signer
            .sign_hash_sync(&final_hash)
            .map_err(|e| format!("Signing error: {e}"))?;

        // 4. Wrap into the ERC-7739 wire format (317 bytes → "0x" + 634 hex chars).
        let wrapped = wrap_erc7739_signature(
            &inner_sig.as_bytes(),
            app_domain_sep,
            order_struct_hash,
            contents_type,
        );
        format!("0x{}", hex::encode(&wrapped))
    } else {
        // Existing plain ECDSA path (EOA / POLY_GNOSIS_SAFE).
        let signing_hash = order.eip712_signing_hash(&domain);
        let signature = signer
            .sign_hash_sync(&signing_hash)
            .map_err(|e| format!("Signing error: {e}"))?;
        format!("0x{}", hex::encode(signature.as_bytes()))
    };

    let side_label = if order_side == BUY { "BUY" } else { "SELL" };


    // zero_hex = 0x followed by 64 zero hex chars (bytes32 zero value).
    // Access the inner [u8; 32] directly to avoid AsRef ambiguity.
    let zero_hex = format!("0x{}", hex::encode(zero32.0));

    // V2 POST /order body:
    //   - "taker", "nonce", "feeRateBps" removed
    //   - "timestamp", "metadata", "builder" added
    //   - "expiration" kept in the wire body (not part of the signed struct in V2,
    //     but still accepted for GTD order-expiry handling)
    let body = serde_json::json!({
        "order": {
            "salt": salt,
            "maker": format!("{order_maker}"),
            "signer": format!("{order_signer}"),
            "tokenId": token_id,
            "makerAmount": maker_amount.to_string(),
            "takerAmount": taker_amount.to_string(),
            "expiration": "0",
            "side": side_label,
            "signatureType": sig_type,
            "timestamp": timestamp_ms.to_string(),
            "metadata": zero_hex,
            "builder": zero_hex,
            "signature": sig_hex,
        },
        "owner": api_key,
        "orderType": order_type,
        "postOnly": post_only,
    });

    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hand_built_domain_separators_match_eip712_for_both_exchanges() {
        for v3 in [false, true] {
            assert_eq!(ctf_exchange_domain_separator(v3), domain_separator(v3).separator(), "v3={v3}");
        }
        assert_ne!(ctf_exchange_domain_separator(false), ctf_exchange_domain_separator(true));
        assert_eq!(domain_separator(true).version.as_deref(), Some("3"));
    }

    #[test]
    fn only_marked_tokens_sign_for_exchange_v3() {
        assert!(!is_v3_token("12345"));
        mark_v3_token("12345");
        mark_v3_token("12345");
        assert!(is_v3_token("12345"));
        assert_eq!(V3_TOKENS.lock().unwrap().iter().filter(|t| *t == "12345").count(), 1);
    }
}
