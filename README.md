# Polymarket Trading Bots | 1¢ & 99¢ Sniper · Copy Trading · Kalshi Arbitrage · Market Maker

**Languages:** [English](README.md) · [中文](public/README.zh-CN.md) · [Русский](public/README.ru.md) · [Español](public/README.es.md)

> **One repo, five Polymarket bots - built and operated by a team running live market-making on Polymarket.**
> **Open-source cores • Paper/dry-run first • Real on-chain execution • Python & Rust**

> **Need help or a production build?**
> 📱 **Telegram**: [t.me/dexoryn](https://t.me/dexoryn) | 🎮 **Discord**: `dexoryn_` | 🐦 **X**: [@Dexoryn](https://x.com/Dexoryn)

---

## 🤖 The bots

| Bot | Status | What it does | Folder |
|-----|--------|--------------|--------|
| **Copy Trading Bot** | <sub>✅ Live-tested, open source</sub> | <sub>Mirrors leader wallets in real time - multi-wallet, predictions & perps, web dashboard</sub> | [`copy-trading-bot/`](copy-trading-bot/) |
| **Polymarket ↔ Kalshi Arbitrage Bot** | <sub>🚧 In development</sub> | <sub>Matches the same event on both venues and surfaces price gaps after fees</sub> | [`kalshi-arbitrage-bot/`](kalshi-arbitrage-bot/) |
| **Market Maker Bot** | <sub>✅ Running live, profitable, open source</sub> | <sub>Rests post-only bids on both sides of BTC 5-minute markets, skewed by inventory, with a request governor and hard loss limits</sub> | [`market-maker-bot/`](market-maker-bot/) |
| **1¢ Sniper Bot** | <sub>✅ Live-tested, profitable, open source</sub> | <sub>Buys the underdog at ~1¢ in BTC 5-minute markets the moment Binance flips toward it - risk 1¢ to win 99¢</sub> | [`1c-99c-sniper-bot/`](1c-99c-sniper-bot/) |
| **99¢ Sniper Bot** | <sub>✅ Live-tested, profitable, open source</sub> | <sub>Buys the near-certain winner at 97–99¢ in the final minutes before resolution</sub> | [`1c-99c-sniper-bot/`](1c-99c-sniper-bot/) |

**Start here:** the copy trading bot and both snipers are live-tested and profitable, and the market maker is running live and profitable. The 1 cent and 99 cent sniper bots share one Rust engine in [`1c-99c-sniper-bot/`](1c-99c-sniper-bot/); set `SNIPER_MODE=1c` or `99c` in `.env` to pick one. The rest are being released one at a time - watch the repo or follow [@Dexoryn](https://x.com/Dexoryn) for each launch.

---

## 🎥 Live execution proof (copy trading bot)

Real on-chain runs from the copy bot in this repo - not simulations.

https://github.com/user-attachments/assets/e62d908d-4dbd-4c7f-93a2-20879baed8da

- **+$80 in ~15 minutes**, bot ran unattended
- A second session the next day added **+$230** - same code, separate run

<p align="center">
  <img src="public/Realtradehistory/securebet.jpg" alt="Copy trading PnL: bot wallet vs securebet target - matching chart shape" width="100%"/>
</p>

Bot wallet (left) vs. the copied trader (right): the **same equity-curve shape** for the day. Full videos, stories, and setup are in [`copy-trading-bot/README.md`](copy-trading-bot/README.md).

---

## 🚀 Quick start (copy trading bot)

```bash
git clone https://github.com/dexorynlabs/polymarket-trading-bots.git
cd polymarket-trading-bots/copy-trading-bot

pip install -r requirements.txt
cp config.yaml.example config.yaml   # keep mode: dry_run for the first run

python -m app.main
# dashboard → http://127.0.0.1:8787
```

Each bot folder is self-contained with its own README, requirements, and config. Nothing here runs with real funds until you explicitly switch it to `real` / live mode.

---

## 🛡 Safety

- Every bot ships **paper / dry-run first**; live mode is opt-in
- Use a dedicated wallet with limited balance
- Never commit `config.yaml`, keys, or API credentials
- Past results do not guarantee future results

---

## 👤 Author & Contact

**Dexoryn Labs** - Polymarket trading automation. We run market-making and execution bots on Polymarket every day; the open-source versions here are the cores we're comfortable publishing.

📱 **Telegram:** [@dexoryn](https://t.me/dexoryn) &nbsp; · &nbsp; 🐦 **X:** [@Dexoryn](https://x.com/Dexoryn) &nbsp; · &nbsp; 🎮 **Discord:** `dexoryn_`

<p align="center">
  <img src="public/dexoryn_tg.jpg" alt="Telegram QR code - @dexoryn" height="260"/>
  &nbsp;&nbsp;
  <img src="public/dexoryn_wechat.png" alt="WeChat QR code - DexorynWe" height="260"/>
</p>

---

## Contributing

See [CONTRIBUTING.md](.github/CONTRIBUTING.md). Community: [Code of Conduct](.github/CODE_OF_CONDUCT.md) · [Security](.github/SECURITY.md) · [MIT License](LICENSE)

## Legal Disclaimer

Trading on Polymarket and Kalshi involves **substantial risk of loss**. Dexoryn is not responsible for losses from using this software. You are solely responsible for wallet security, configuration, and capital at risk.

**Only trade with funds you can afford to lose.**
