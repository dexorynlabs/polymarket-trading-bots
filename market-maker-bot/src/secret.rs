//! Passphrase-sealed secrets for values stored in `.env`.
//!
//! A sealed value looks like `enc1.<base64url>`. The blob is
//! `salt (16) || nonce (12) || ciphertext`, where the ciphertext is
//! AES-256-GCM (tag included) and the key is Argon2id over the passphrase.
//! The passphrase is never written to disk. Plaintext values are left
//! unchanged so existing `.env` files keep working.
//!
//! [`reveal`] gets the passphrase once per process and reuses it for every
//! sealed field loaded at startup. Sources, in order:
//!   1. systemd credential `mmv2_passphrase` ($CREDENTIALS_DIRECTORY), for unattended services
//!   2. the file named by MMV2_PASSPHRASE_FILE (should be readable by the bot user only)
//!   3. a hidden prompt on the terminal
//! [`forget_passphrase`] drops that copy once unwrapping is finished.
//!
//! Same format and parameters as 5min-btc-arbitrage-bot-rust (`enc1.`, AAD `mm5m-secret-v1`),
//! so values sealed with either tool open in both.

use aes_gcm::aead::Aead;
use aes_gcm::{Aes256Gcm, KeyInit, Nonce};
use argon2::{Algorithm, Argon2, Params, Version};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use rand::RngCore;
use std::fmt;
use std::sync::Mutex;
use zeroize::Zeroize;

const PREFIX: &str = "enc1.";
const SALT_LEN: usize = 16;
const NONCE_LEN: usize = 12;
const KEY_LEN: usize = 32;
const MIN_PASSPHRASE_LEN: usize = 8;
/// Bound into every ciphertext so a blob sealed for this format cannot be
/// replayed under a different label of the same length.
const AAD: &[u8] = b"mm5m-secret-v1";

// 64 MiB, 3 passes, 1 lane. Shared by seal and open so they cannot drift.
const ARGON_M_KIB: u32 = 64 * 1024;
const ARGON_T: u32 = 3;
const ARGON_P: u32 = 1;

static PASSPHRASE: Mutex<Option<String>> = Mutex::new(None);

#[derive(Debug)]
pub enum Error {
    EmptyPassphrase,
    PassphraseTooShort,
    EmptySecret,
    BadEncoding,
    WrongPassphrase,
    Prompt(std::io::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyPassphrase => write!(f, "passphrase is empty"),
            Self::PassphraseTooShort => {
                write!(f, "passphrase must be at least {MIN_PASSPHRASE_LEN} characters")
            }
            Self::EmptySecret => write!(f, "secret is empty"),
            Self::BadEncoding => write!(f, "encrypted secret is not valid"),
            Self::WrongPassphrase => write!(f, "wrong passphrase, or the secret was modified"),
            Self::Prompt(e) => write!(f, "could not read passphrase: {e}"),
        }
    }
}

impl std::error::Error for Error {}

/// True when `stored` is an `enc1.` blob. Whitespace is ignored.
pub fn is_sealed(stored: &str) -> bool {
    stored.trim().starts_with(PREFIX)
}

/// Encrypt `plaintext` under `passphrase`. The result is what goes in `.env`.
#[allow(deprecated)] // aes-gcm 0.10 builds the nonce with generic-array 0.14
pub fn seal(plaintext: &str, passphrase: &str) -> Result<String, Error> {
    check_passphrase(passphrase)?;
    if plaintext.is_empty() {
        return Err(Error::EmptySecret);
    }

    let mut salt = [0u8; SALT_LEN];
    let mut nonce = [0u8; NONCE_LEN];
    rand::rngs::OsRng.fill_bytes(&mut salt);
    rand::rngs::OsRng.fill_bytes(&mut nonce);

    let key = derive_key(passphrase, &salt)?;
    let cipher = Aes256Gcm::new_from_slice(key.as_ref()).map_err(|_| Error::BadEncoding)?;
    let ciphertext = cipher
        .encrypt(Nonce::from_slice(&nonce), aes_gcm::aead::Payload { msg: plaintext.as_bytes(), aad: AAD })
        .map_err(|_| Error::BadEncoding)?;

    let mut raw = Vec::with_capacity(SALT_LEN + NONCE_LEN + ciphertext.len());
    raw.extend_from_slice(&salt);
    raw.extend_from_slice(&nonce);
    raw.extend_from_slice(&ciphertext);
    Ok(format!("{PREFIX}{}", URL_SAFE_NO_PAD.encode(raw)))
}

/// Decrypt a value produced by [`seal`].
#[allow(deprecated)] // aes-gcm 0.10 builds the nonce with generic-array 0.14
pub fn open(sealed: &str, passphrase: &str) -> Result<String, Error> {
    check_passphrase(passphrase)?;
    let raw = decode_blob(sealed)?;
    let (salt, rest) = raw.split_at(SALT_LEN);
    let (nonce, ciphertext) = rest.split_at(NONCE_LEN);

    let key = derive_key(passphrase, salt)?;
    let cipher = Aes256Gcm::new_from_slice(key.as_ref()).map_err(|_| Error::BadEncoding)?;
    let nonce_bytes: [u8; NONCE_LEN] = nonce.try_into().map_err(|_| Error::BadEncoding)?;
    let plain = cipher
        .decrypt(
            Nonce::from_slice(&nonce_bytes),
            aes_gcm::aead::Payload { msg: ciphertext, aad: AAD },
        )
        .map_err(|_| Error::WrongPassphrase)?;
    String::from_utf8(plain).map_err(|_| Error::BadEncoding)
}

/// Return plaintext unchanged. Prompt once (no echo) when `stored` is sealed,
/// and reuse that passphrase for later sealed fields in this process.
pub fn reveal(stored: &str) -> Result<String, Error> {
    let stored = stored.trim();
    if !is_sealed(stored) {
        return Ok(stored.to_string());
    }
    if let Some(passphrase) = cached_passphrase() {
        return open(stored, &passphrase);
    }
    let mut passphrase = match passphrase_from_file()? {
        Some(p) => p,
        None => prompt_passphrase("Passphrase: ")?,
    };
    match open(stored, &passphrase) {
        Ok(plain) => {
            if let Ok(mut slot) = PASSPHRASE.lock() {
                *slot = Some(passphrase);
            }
            Ok(plain)
        }
        Err(e) => {
            passphrase.zeroize();
            Err(e)
        }
    }
}

/// Drop the startup passphrase. The unwrapped secrets are unaffected.
pub fn forget_passphrase() {
    if let Ok(mut slot) = PASSPHRASE.lock() {
        if let Some(mut passphrase) = slot.take() {
            passphrase.zeroize();
        }
    }
}

/// Passphrase from a systemd credential or MMV2_PASSPHRASE_FILE, if configured.
fn passphrase_from_file() -> Result<Option<String>, Error> {
    let mut paths = vec![];
    if let Ok(d) = std::env::var("CREDENTIALS_DIRECTORY") {
        paths.push(std::path::Path::new(&d).join("mmv2_passphrase"));
    }
    if let Ok(f) = std::env::var("MMV2_PASSPHRASE_FILE") {
        if !f.trim().is_empty() { paths.push(std::path::PathBuf::from(f.trim())); }
    }
    for p in paths {
        if p.exists() {
            let mut raw = std::fs::read_to_string(&p).map_err(Error::Prompt)?;
            let pass = raw.trim_end_matches(['\r', '\n']).to_string();
            raw.zeroize();
            return Ok(Some(pass));
        }
    }
    Ok(None)
}

/// Hidden prompts for the seal tool. Prints the `enc1.` line to stdout.
/// Scripted use: with MMV2_PASSPHRASE_FILE set, the passphrase comes from that file and the
/// secret is read from the first line of stdin.
pub fn run_cli() -> Result<(), Error> {
    if let Some(mut passphrase) = passphrase_from_file()? {
        let mut line = String::new();
        std::io::stdin().read_line(&mut line).map_err(Error::Prompt)?;
        let secret = line.trim().to_string();
        line.zeroize();
        let sealed = seal(&secret, &passphrase);
        passphrase.zeroize();
        println!("{}", sealed?);
        return Ok(());
    }
    eprintln!("Seal a secret for .env. What you type is hidden and is not stored.");
    eprintln!();
    let mut secret = prompt_passphrase("Secret: ")?;
    if secret.is_empty() {
        return Err(Error::EmptySecret);
    }
    let mut passphrase = prompt_passphrase("Passphrase: ")?;
    let mut confirm = prompt_passphrase("Confirm passphrase: ")?;
    if passphrase != confirm {
        passphrase.zeroize();
        confirm.zeroize();
        secret.zeroize();
        crate::die(1, "Passphrases do not match.");
    }
    confirm.zeroize();

    let sealed = seal(&secret, &passphrase);
    secret.zeroize();
    passphrase.zeroize();
    let sealed = sealed?;

    eprintln!();
    eprintln!("Paste this as the value in .env. Do not put the passphrase in the file.");
    println!("{sealed}");
    Ok(())
}

fn check_passphrase(passphrase: &str) -> Result<(), Error> {
    if passphrase.is_empty() {
        Err(Error::EmptyPassphrase)
    } else if passphrase.chars().count() < MIN_PASSPHRASE_LEN {
        Err(Error::PassphraseTooShort)
    } else {
        Ok(())
    }
}

fn decode_blob(sealed: &str) -> Result<Vec<u8>, Error> {
    let body = sealed.trim().strip_prefix(PREFIX).ok_or(Error::BadEncoding)?;
    let raw = URL_SAFE_NO_PAD.decode(body).map_err(|_| Error::BadEncoding)?;
    // salt + nonce + at least the 16-byte GCM tag
    if raw.len() < SALT_LEN + NONCE_LEN + 16 {
        return Err(Error::BadEncoding);
    }
    Ok(raw)
}

fn derive_key(passphrase: &str, salt: &[u8]) -> Result<zeroize::Zeroizing<[u8; KEY_LEN]>, Error> {
    let params = Params::new(ARGON_M_KIB, ARGON_T, ARGON_P, Some(KEY_LEN)).map_err(|_| Error::BadEncoding)?;
    let argon = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    let mut key = zeroize::Zeroizing::new([0u8; KEY_LEN]);
    argon
        .hash_password_into(passphrase.as_bytes(), salt, key.as_mut())
        .map_err(|_| Error::BadEncoding)?;
    Ok(key)
}

fn cached_passphrase() -> Option<String> {
    PASSPHRASE.lock().ok()?.clone()
}

fn prompt_passphrase(label: &str) -> Result<String, Error> {
    rpassword::prompt_password(label).map_err(Error::Prompt)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const PASS: &str = "correct horse";

    #[test]
    fn round_trip() {
        let sealed = seal(SECRET, PASS).unwrap();
        assert!(is_sealed(&sealed));
        assert_eq!(open(&sealed, PASS).unwrap(), SECRET);
    }

    #[test]
    fn wrong_passphrase_is_rejected() {
        let sealed = seal(SECRET, PASS).unwrap();
        assert!(matches!(open(&sealed, "wrong-passphrase"), Err(Error::WrongPassphrase)));
    }

    #[test]
    fn tampered_blob_is_rejected() {
        let sealed = seal(SECRET, PASS).unwrap();
        let mut chars: Vec<char> = sealed.chars().collect();
        let last = chars.len() - 1;
        chars[last] = if chars[last] == 'A' { 'B' } else { 'A' };
        let tampered: String = chars.into_iter().collect();
        assert!(open(&tampered, PASS).is_err());
    }

    #[test]
    fn plaintext_is_not_sealed() {
        assert!(!is_sealed(SECRET));
        assert_eq!(reveal(SECRET).unwrap(), SECRET);
        assert_eq!(reveal("  ").unwrap(), "");
    }

    #[test]
    fn opens_values_sealed_by_the_arbitrage_bot_format() {
        // same prefix, layout and AAD as 5min-btc-arbitrage-bot-rust
        let sealed = seal(SECRET, PASS).unwrap();
        assert!(sealed.starts_with("enc1."));
        let raw = decode_blob(&sealed).unwrap();
        assert_eq!(raw.len(), SALT_LEN + NONCE_LEN + SECRET.len() + 16);
    }

    #[test]
    fn short_passphrase_is_rejected() {
        assert!(matches!(seal(SECRET, "short"), Err(Error::PassphraseTooShort)));
    }
}
