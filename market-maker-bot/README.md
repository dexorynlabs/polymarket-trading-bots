# Polymarket BTC 5-Minute Market Maker Bot

> Part of the [Polymarket Trading Bots](../README.md) pack

An open-source **Polymarket market maker bot** for the BTC Up/Down 5-minute markets, written in Rust. It rests post-only BUY orders on both UP and DOWN a few cents under its fair value, skews them by inventory, and holds positions to settlement. Paper, selftest and delay-probe modes run the same order manager as live trading.

```bash
MODE=paper      # live market data, virtual orders (default)
MODE=live       # real post-only orders
```

The strategy is **running live and profitable** on Polymarket.

## Same strategy as this Polymarket trader

| Trader | Wallet | Strategy |
|---|---|---|
| [@goodfallen](https://polymarket.com/@goodfallen) | [`0x0ca4e9d27ff826a109ecbf74754fb66b93f277a6`](https://polymarket.com/profile/0x0ca4e9d27ff826a109ecbf74754fb66b93f277a6) | quotes post-only bids on both sides of BTC 5-minute markets and holds to settlement |

@goodfallen runs the **current version** of this market maker; this folder is an **older version** of the same bot. Open the profile to see the pattern on real fills: the same markets, two-sided bids under fair value, every position held to settlement.

📣 **More about this bot:** [our post on X](https://x.com/Dexoryn/status/2093647118573477962)

## What it does

| | |
|---|---|
| **Market** | Polymarket BTC Up/Down, 5-minute (or 1-hour with `MARKET=1h`) |
| **Orders** | post-only BUY on UP and DOWN, `QUOTE_H_CENTS` under fair value |
| **Fair value** | Black-Scholes digital on Binance spot, corrected to the Chainlink settlement price, blended with the Polymarket book microprice |
| **Inventory** | quotes skew away from the heavy side; capped at `NET_CAP_SHARES` imbalance |
| **Exit** | none: every position is held to settlement |
| **Order size** | 10 shares per side (minimum 5) |
| **Daily loss stop** | $150 |

## Features

- **Request governor.** At most `MAX_INFLIGHT` (2) order requests are in flight. Cancels go first, and both sides go in one batch request. A resting order moves only when its target moves `REPRICE_THR_CENTS` or more, so it keeps its place in the queue.
- **Toxic-zone filter.** It skips any side whose fair value is 40–59¢, does not quote in the first 120 s or the last 15 s, and pauses a side for 3 s after it gets filled.
- **Binance pull.** A $12 BTC move within 0.5 s cancels the whole market in one request and pauses quoting for 2 s.
- **Protocol V1 and V2 markets.** Orders are signed for the CTF Exchange (v1) or ExchangeV3 (Protocol V2, EIP-712 domain version `"3"`), depending on the market's Gamma `version`.
- **No Chainlink key needed.** The strike comes from Polymarket's published start price plus Binance 1 s klines.
- **Safety.** Fills come only from the user channel. It has a cancel-on-disconnect heartbeat, a daily loss limit, a per-market cost cap, a free-balance floor, and inventory that survives a restart.

## How it decides

On every book change, trade, Binance tick (at most every 50 ms) and once a second, for the current BTC 5-minute market:

1. **Strike.** About 2 s into each market the bot reads the Chainlink start price from Polymarket and the Binance 1 s closes of the previous minute. From these it computes `basis = Binance(start-1) - open` and the strike `K = mean Binance(start-60..start-1) - basis`. Its median error against the official price to beat was $1.8 (max $4.4). It fetches the price again at +20, +60 and +120 s, because Polymarket sometimes revises it, and falls back to its own average after `K_FALLBACK_S`.
2. **Black-Scholes value** `bs`: a digital option on `Binance - basis` against `K`. Sigma is an EWMA of 1 s moves × `VOL_EARLY_MULT` (1.5 until 120 s, fading to 1 at 240 s).
3. **Fair value** of UP = `BS_WEIGHT × bs + (1 - BS_WEIGHT) × (micro + lead)`. `micro` is the UP book microprice. `lead` is the part of the latest Black-Scholes move the book has not followed yet, capped at `LEAD_CAP_CENTS`.
4. **Targets**, with `r = fair - SKEW_K_CENTS × (UP - DOWN shares) / 10` and `h = QUOTE_H_CENTS`:
   - BUY UP at `floor(r - h)`.
   - BUY DOWN at `floor(100 - r - h)`.

   Each order stays one tick under that token's ask. A side is skipped when its fair value is in `[ZONE_LO, ZONE_HI)`, in the first `START_QUOTE_S` or last `STOP_BEFORE_CLOSE_S` seconds, within `FILL_PAUSE_S` of a fill, at `NET_CAP_SHARES` imbalance, or within 2 s of a Binance pull.
5. **Order manager.** Cancels go at once (`DELETE /orders`). New orders go out only while fewer than `MAX_INFLIGHT` requests are in flight (`POST /orders`). If Polymarket refuses a batch, it falls back to single requests.
6. **Settlement.** Positions are held to the end of the market. The winner comes from Gamma `outcomePrices`.

## ⚠️ Know the risk

- **This open-source version is older than the live one.** In paper tests with realistic order delays, its configurations lost money or were not statistically significant (see [Test results](#test-results)). Run `MODE=paper` first, and trade live only with money you can afford to lose.
- **Adverse selection is the main loss.** Takers pick off quotes while cancels are still in flight. From a VPS near Polymarket, order placement takes ~100–300 ms at p50 but 0.7–3 s at p90 in busy periods.
- **Every fill is held to settlement.** A side that keeps getting filled as BTC moves against it builds a losing position; the skew and `NET_CAP_SHARES` slow this down but do not stop it.
- **Size matters.** At 10 shares a market uses about $100 on average and up to about $600. Start with `ORDER_SIZE_SHARES=5`.

## Quick start

```bash
cd market-maker-bot
cargo build --release

cp .env.example .env               # MODE=paper by default
./target/release/mm_v2
```

Paper mode needs no keys and sends nothing. The bot reads `.env` from the working directory.

| Mode | What it does |
|---|---|
| `MODE=paper` | live market data, virtual orders (default) |
| `MODE=selftest` | checks keys, balance and approvals; places one 5-share post-only order at 1¢ and cancels it (costs at most $0.05) |
| `MODE=probe` | measures order/cancel delay at 1, 3, 6 and 10 requests in flight with 1¢ orders (nothing fills) |
| `MODE=live` | real post-only orders |

## Going live

**1. Keys.** Fill these in `.env` (see [.env.example](.env.example)):

| Variable | |
|---|---|
| `POLYGON_PRIVATE_KEY` | the key that signs orders |
| `POLYMARKET_FUNDER` | the address that holds the funds (your Polymarket wallet) |
| `POLYMARKET_SIGNATURE_TYPE` | `0` plain wallet (funder = key address), `1` email / Magic login, `2` browser wallet with Polymarket Safe, `3` deposit wallet |
| `CLOB_API_KEY`, `CLOB_API_SECRET`, `CLOB_API_PASSPHRASE` | CLOB API credentials. **Use a key no other bot uses:** the cancel-on-disconnect heartbeat cancels every order of that key |
| `POLYMARKET_SIGNER` | only if your setup uses a separate API-key address |

Secrets can be stored encrypted: run `./mm_v2 seal` and paste the printed `enc1.` value into `.env` (see [Encrypted keys](#encrypted-keys)).

**2. Selftest.** `MODE=selftest ./target/release/mm_v2` checks auth, balance, the market's exchange version, the pUSD approval for the V2 exchange, the user channel, and one post-only order placed and cancelled. It must end with **`SELFTEST PASSED`**. If the V2 approval is 0, make one small trade on a BTC 5-minute market on polymarket.com, which sets it.

**3. Delay probe (optional, ~10 minutes).** `MODE=probe ./target/release/mm_v2` prints p10/p50/p90 place and cancel times per concurrency level and writes `LOG_DIR/probe_<time>.jsonl`.

**4. Paper, long enough to judge.** `MODE=paper RUN_HOURS=24 ./target/release/mm_v2`. `PAPER_LATENCY=live` samples order delays from measured live delays; `PAPER_LATENCY=1000` uses a fixed 1 s delay. Judge it over 200+ markets, not a few hours.

**5. Live.** Set `MODE=live` and run it. Ctrl-C / SIGTERM cancels every order before exiting. Turn on Polymarket's auto-claim so winning shares turn back into USDC. The bot skips a market when free USDC is under `MIN_FREE_USD`, and stops for the rest of the UTC day at `MAX_DAILY_LOSS_USD`.

## Configuration

Every setting is in [.env.example](.env.example) with a comment. The ones that matter most:

| Variable | Default | |
|---|---|---|
| `MARKET` | `5m` | `5m` or `1h` BTC Up/Down |
| `ORDER_SIZE_SHARES` | 10 | shares per order (minimum 5) |
| `QUOTE_H_CENTS` | 2 | bid this far under fair on each side |
| `REPRICE_THR_CENTS` | 2 | move a resting order only if its target moved this much |
| `BS_WEIGHT` | 0 | 1 = plain Black-Scholes fair, 0 = book microprice + lead |
| `SKEW_K_CENTS` / `NET_CAP_SHARES` | 4 / 20 | inventory skew per 10 shares / imbalance cap |
| `ZONE_LO_CENTS` / `ZONE_HI_CENTS` | 40 / 60 | no quotes on a side with fair in this range |
| `MAX_INFLIGHT` | 2 | order requests in flight at once |
| `MAX_DAILY_LOSS_USD` | 150 | stop for the rest of the UTC day |
| `MAX_WINDOW_COST_USD` | 700 | stop bidding in a market after spending this |
| `MIN_FREE_USD` | 800 | skip markets below this free balance |

The best paper setting found was `BS_WEIGHT=1 QUOTE_H_CENTS=5 REPRICE_THR_CENTS=4` (see below).

**Never commit `.env`.** It is gitignored, and it holds your private key. Use a wallet dedicated to this bot.

## Safety

- **Fills** come only from Polymarket's user channel and are never assumed. The bot does not quote while that channel is down. Orders whose request timed out are treated as unknown until they are seen or cancelled.
- **Stale data.** Quotes are pulled when Binance is quiet for `STALE_BINANCE_MS`.
- **Market check.** It trades only BTC Up/Down markets on protocol v1 or v2 that are not neg-risk; anything else is skipped with a log line.
- **Cancel-on-disconnect heartbeat** (`HEARTBEAT=1`). If the bot or its network dies, Polymarket cancels its orders after about 10 s.
- **Cancels.** All orders are cancelled at start-up, at every market close, and on Ctrl-C / SIGTERM.
- **Restarts.** Inventory is saved to `logs/inventory.json`, so a restart in the middle of a market keeps its shares, cost and skew.
- **Limits.** `MAX_DAILY_LOSS_USD`, `MAX_WINDOW_COST_USD` and `MIN_FREE_USD`. The bot halts after 20 real order errors in a row. "Would cross", min-size and 425/429/503 rejections only pause that side for 1 s.

## Test results

Paper trading, 10 shares, order delays sampled from measured live delays, Nov 26–29 2026:

| Variant | Markets | P&L per market | t |
|---|---|---|---|
| Defaults (book-anchored fair, h 2¢) | 176 | −$2.06 | −6.9 |
| Same, fixed 1000 ms delay | 176 | −$2.39 | −6.3 |
| `BS_WEIGHT=1` (Black-Scholes fair) | 176 | −$1.22 | −3.0 |
| No 40–59¢ zone, quoting from 5 s | 176 | −$4.30 | −12.7 |
| `BS_WEIGHT=1`, h 5¢, reprice 4¢ | 509 | +$0.28 | 1.19 |
| Same at 30 shares | ~170 | negative | – |
| BTC 1h markets (all variants) | ~36 | negative | – |

The h 5¢ / reprice 4¢ setting was the only one positive over 300+ markets. It peaked at +$0.48/market and then lost over the next night. No configuration has passed the bar of t ≥ 2 over 200+ markets.

Earlier live runs of the predecessor bot (the same quoting idea without the governor) lost about 1–2¢ per share, from adverse selection: takers picked off quotes while the slow cancels were still in flight.

## Logs

Written to `LOG_DIR/<run>/`:

| File | Content |
|---|---|
| `windows.jsonl` | one line per settled market: winner, strike source, shares UP/DOWN, cost, P&L, cumulative, today, orders, requests, median request ms, pulls |
| `fills.jsonl` | every fill: second in market, side, price, shares, fair, Black-Scholes value, book mid, net inventory |
| `orders.jsonl` | every order placed / rejected / cancelled, and every request (kind, ms, requests in flight) |
| `state.jsonl` | every second: fair, book mid, spot − strike, inventory |

Summary of a run:

```bash
python3 -c "import json;w=[json.loads(l) for l in open('PATH/windows.jsonl')];print(len(w),'markets',round(sum(x['pnl'] for x in w),2),'USD')"
```

## Encrypted keys

Any secret in `.env` can be an `enc1.` value: AES-256-GCM with an Argon2id key.

- `mm_v2 seal` asks for the secret and a passphrase without showing them, and prints the `enc1.` value.
- For scripted sealing, set `MMV2_PASSPHRASE_FILE` and pipe the secret to stdin.
- At start-up the passphrase comes from the systemd credential `mmv2_passphrase`, else from `MMV2_PASSPHRASE_FILE`, else from a hidden prompt. Paper mode never asks.

## Layout

```
.env.example            every setting (copy to .env; gitignored)
src/
  main.rs               modes, start-up, feed tasks
  config.rs             .env → settings
  engine.rs             per-market loop, order manager, risk, settlement, logs
  strategy.rs           quote targets, zone, skew
  fair.rs               spot/basis, sigma, Black-Scholes digital
  feeds.rs              Binance, Polymarket market/user WS, Gamma, keyless Chainlink strike
  clob/                 CLOB auth (L2 HMAC), EIP-712 order signing (v1 / V2), REST
  paper.rs              paper fills with queue position and sampled delays
  selftest.rs, probe.rs selftest and delay probe
  secret.rs             enc1. sealing
```

## Tests

```bash
cargo test            # fair value, quote rule, governor, paper fill/queue model, WS parsers, market-version guard
```

- Linux builds use rustls (the default feature).
- On Windows without a C compiler, type-check with `cargo check --no-default-features --features native`.
- For real Windows builds, use the MSVC toolchain: `cargo +stable-x86_64-pc-windows-msvc build --release`.

## FAQ

**How does a Polymarket market maker bot make money?**
It rests bids on both sides of a market below fair value. If both sides fill, it owns UP + DOWN for less than $1 and earns the spread at settlement. The risk is filling only on the side that turns out to lose.

**Which markets does it trade?**
Polymarket's BTC Up/Down 5-minute markets, or the 1-hour markets with `MARKET=1h`.

**Is it profitable?**
This open-source version is not proven: every paper configuration so far lost money or was not statistically significant; see [Test results](#test-results). The current version runs live on [@goodfallen](https://polymarket.com/@goodfallen). Treat this one as a starting point for your own research.

**Do I need a wallet or API keys to try it?**
No. `MODE=paper` reads live Polymarket and Binance data and simulates fills without sending orders. Keys are only needed for `selftest`, `probe` and `live`.

**Why post-only orders?**
Post-only orders never take liquidity, so the bot never pays taker fees and never crosses the spread by accident. An order that would cross is rejected, and that side pauses for 1 s.

---

← Back to the [bot pack](../README.md) · Post about this bot: [X @Dexoryn](https://x.com/Dexoryn/status/2093647118573477962) · Questions: [Telegram @dexoryn](https://t.me/dexoryn).
