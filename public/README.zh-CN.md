# Polymarket 交易机器人合集 | 1 美分 & 99 美分狙击 · 跟单 · Kalshi 套利 · 做市

**语言：** [English](../README.md) · [中文](README.zh-CN.md) · [Русский](README.ru.md) · [Español](README.es.md)

> **一个仓库，五个 Polymarket 机器人 — 由每天在 Polymarket 上实盘做市的团队构建与运营。**
> **开源核心 • 默认模拟/干跑 • 真实链上执行 • Python & Rust**

> **需要帮助或生产版本？**
> 📱 **Telegram**：[t.me/dexoryn](https://t.me/dexoryn) | 🎮 **Discord**：`dexoryn_` | 🐦 **X**：[@Dexoryn](https://x.com/Dexoryn)

---

## 🤖 机器人列表

| 机器人 | 状态 | 功能 | 目录 |
|--------|------|------|------|
| **跟单机器人** | ✅ 实盘验证，已开源 | 实时镜像领头钱包 — 多钱包、预测市场与永续、Web 仪表盘 | [`copy-trading-bot/`](../copy-trading-bot/) |
| **Polymarket ↔ Kalshi 套利机器人** | 🚧 开发中 | 匹配两个平台上的同一事件，计算扣费后的价差 | [`kalshi-arbitrage-bot/`](../kalshi-arbitrage-bot/) |
| **做市机器人** | 🧪 开源 (Rust)，研究版 — 先模拟盘 | 在 BTC 5 分钟市场双边挂 post-only 买单，按库存调整报价，带亏损上限 | [`market-maker-bot/`](../market-maker-bot/) |
| **1 美分狙击机器人** | ✅ 实盘验证，盈利，已开源 | 在 BTC 5 分钟市场中，当 Binance 行情转向时以约 1 美分买入落后的一方 — 风险 1 美分，博取 99 美分 | [`1c-99c-sniper-bot/`](../1c-99c-sniper-bot/) |
| **99 美分狙击机器人** | ✅ 实盘验证，盈利，已开源 | 在结算前最后几分钟以 97–99 美分买入近乎确定获胜的一方 | [`1c-99c-sniper-bot/`](../1c-99c-sniper-bot/) |

**从这里开始：** 跟单机器人和两个狙击机器人均已实盘验证并盈利。1 美分与 99 美分狙击机器人共用 [`1c-99c-sniper-bot/`](../1c-99c-sniper-bot/) 中的同一个 Rust 引擎，在 `.env` 中设置 `SNIPER_MODE=1c` 或 `99c` 即可切换。其余机器人将逐个发布 — 关注本仓库或 [@Dexoryn](https://x.com/Dexoryn) 获取每次发布。

独立跟单仓库：[中文版](https://github.com/dexoryn-china/polymarket-copy-trading-bot) · [English](https://github.com/dexorynlabs/polymarket-copy-trading-bot)

---

## 🎥 实盘执行证明（跟单机器人）

来自本仓库跟单机器人的真实链上运行 — 非模拟。

https://github.com/user-attachments/assets/2194ef92-b0f7-40e1-9835-4d2965e85e81

- **约 15 分钟 +$80**，机器人无人值守运行
- 次日第二次会话再 **+$230** — 同一代码，独立运行

<p align="center">
  <img src="Realtradehistory/securebet.jpg" alt="跟单盈亏：机器人钱包 vs securebet 目标 - 曲线形状一致" width="100%"/>
</p>

机器人钱包（左）与被跟单交易者（右）：当日**相同的权益曲线形状**。完整视频、故事与配置见 [`copy-trading-bot/public/README.zh-CN.md`](../copy-trading-bot/public/README.zh-CN.md)。

---

## 🚀 快速开始（跟单机器人）

```bash
git clone https://github.com/dexorynlabs/polymarket-trading-bots.git
cd polymarket-trading-bots/copy-trading-bot

pip install -r requirements.txt
cp config.yaml.example config.yaml   # 首次运行保持 mode: dry_run

python -m app.main
# 仪表盘 → http://127.0.0.1:8787
```

每个机器人目录自包含：各自的 README、依赖与配置。在你明确切换为 `real` / 实盘模式之前，不会动用真实资金。

---

## 🛡 安全

- 所有机器人**默认模拟/干跑**，实盘需手动开启
- 使用余额有限的专用钱包
- 切勿提交 `config.yaml`、私钥或 API 凭证
- 过往表现不代表未来结果

---

## 👤 作者与联系

**Dexoryn Labs** — Polymarket 交易自动化。我们每天在 Polymarket 上运行做市与执行机器人；这里开源的是我们愿意公开的核心部分。

📱 **Telegram：** [@dexoryn](https://t.me/dexoryn) &nbsp; · &nbsp; 🐦 **X：** [@Dexoryn](https://x.com/Dexoryn) &nbsp; · &nbsp; 🎮 **Discord：** `dexoryn_`

<p align="center">
  <img src="dexoryn_tg.jpg" alt="Telegram 二维码 - @dexoryn" height="260"/>
  &nbsp;&nbsp;
  <img src="dexoryn_wechat.png" alt="微信二维码 - DexorynWe" height="260"/>
</p>

---

## 贡献

详见 [CONTRIBUTING.md](../.github/CONTRIBUTING.md)。社区：[行为准则](../.github/CODE_OF_CONDUCT.md) · [安全](../.github/SECURITY.md) · [MIT 许可证](../LICENSE)

## 法律声明

在 Polymarket 与 Kalshi 交易存在**重大亏损风险**。Dexoryn 不对使用本软件造成的损失负责。钱包安全、配置与资金风险由您自行承担。

**请仅使用您能承受损失的资金进行交易。**

问题咨询：[@dexoryn](https://t.me/dexoryn) · 有帮助请 ⭐ Star。
