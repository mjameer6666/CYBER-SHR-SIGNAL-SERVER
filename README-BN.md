# CYBER SHR Signal Server — Render-এ বসানো

CYBER SHR 1K Signal Engine V4-এর backend সার্ভার। Binance Futures-এর public ডেটা দিয়ে scan, BUY/SELL/WAIT সিগন্যাল, backtest, paper trading আর ML feature-এর কাজ করে।

## সৎ সীমা

- এটা **research/paper tool** — আসল টাকায় order পাঠায় না, API key লাগে না, key বসানোর জায়গাও নেই।
- সিগন্যালের score লাভের নিশ্চয়তা নয়। আসল টাকার আগে paper trading আর out-of-sample যাচাই দরকার।
- Render ফ্রি প্ল্যানে ১৫ মিনিট কেউ না ডাকলে সার্ভার ঘুমিয়ে যায়; পরের ডাকে জাগতে প্রায় ১ মিনিট লাগতে পারে।
- ফ্রি প্ল্যানে স্থায়ী ডিস্ক নেই — সার্ভার restart/ঘুম থেকে জাগলে history, paper ledger আর ML feature-এর ডেটাবেস মুছে নতুন করে শুরু হতে পারে।
- Binance কোনো অঞ্চল থেকে 451 দিলে scan-এ error JSON আসবে, সার্ভার ভেঙে পড়বে না।
- **Futures মোডের ডেটা Binance থেকে নয়:** Binance Futures (fapi) এই দেশ থেকে ও Render থেকে 451 আটকানো, তাই `market=futures` মোডে ডেটা আসে **Bitget USDT-Futures** থেকে (Bitget ব্যর্থ হলে **OKX USDT-SWAP** fallback)। দাম Binance-এর প্রায় একই, কিন্তু হুবহু এক নয় — ছোট পার্থক্য থাকতে পারে। funding rate, open interest, order book ও long/short ratio Bitget-এর আসল মান; taker ratio পাওয়া যায় না বলে neutral ধরা হয়। এটা শুধু ডেটা/সিগন্যাল — **আসল order নয়**, কোনো exchange-এই order পাঠানো হয় না।

## v4.9.0 — অডিট ফিক্স (2026-12-24)

- Score-এর risk_filter অংশ আগে শুধু BUY-কে +5 দিত (SELL পেত না); এখন দুই দিকেই সমান। Backtest-এও একই বাগ ছিল, ঠিক হয়েছে।
- Stablecoin (USDC/U/USD1 ইত্যাদি) ও leveraged token universe থেকে বাদ — ওগুলোতে সিগন্যাল/paper ট্রেড হবে না।
- ভুল symbol/অসম্পূর্ণ ডেটায় ML probability আর আসবে না (আগে default feature দিয়ে ভুয়া সংখ্যা আসত)।
- Paper PnL থেকে এখন ফি কাটা হয় (প্রতি পাশে 4 bps, `PAPER_FEE_BPS`); gap-এ SL পেরিয়ে গেলে আসল দামে exit; খোলা position scan-এর বাইরে থাকলেও SL/TP যাচাই হয়; একসঙ্গে সর্বোচ্চ ১০টা খোলা position।
- ML: ট্রেনিংয়ে ধ্রুবক/কৃত্রিম feature (order book/OI/funding/score ইত্যাদি) বাদ, আসল ADX, walk-forward-এ label leakage purge, ঐতিহাসিক ডেটা ~৩.৫ দিনের বদলে ~১০ দিন। **Deploy-এর পর একবার `/ml/train` চালাতে হবে** (নইলে পুরোনো মডেলই চলবে, feature তালিকা meta থেকে পড়া হয় বলে ভাঙবে না)।
- Backtest: entry পরের candle-এর open-এ, compounded return, ফি-র লেবেল ঠিক; sweep অনেক দ্রুত (component cache)।
- নিরাপত্তা: Render-এ `ADMIN_TOKEN` env বসালে সব POST-এ `X-Admin-Token` header লাগবে (না বসালে আগের মতো খোলা)। ভারী endpoint-এ rate limit আছে।
- Upstream 429/5xx-এ সীমিত retry, ছোট cache; সাময়িক ভুলে সার্ভার স্থায়ী spot-mirror মোডে আটকাবে না।

## Render-এ বসানোর ধাপ

1. GitHub-এ নতুন repo বানাও (প্রস্তাবিত নাম: `CYBER-SHR-SIGNAL-SERVER`) আর এই ফোল্ডারের সব ফাইল root-এ তোলো (`main.py`, বাকি `.py`, `requirements.txt`, `render.yaml`)।
2. Render-এ নিজে GitHub দিয়ে লগইন করো।
3. **New → Blueprint** বেছে repo-টা ধরিয়ে দাও; `render.yaml` থেকে সার্ভিস নিজে তৈরি হবে (free plan, health check `/health`)।
4. Deploy শেষ হলে Render একটা লিংক দেবে, যেমন `https://cyber-shr-signal-server.onrender.com`।
5. যাচাই: লিংকের শেষে `/health` খুললে `"status": "ok"` আসবে; `/docs` খুললে সব endpoint-এর তালিকা দেখা যাবে; `/scan?interval=5m&universe_limit=10` দিলে scan-এর ফল আসবে।

## লোকালে চালানো

```bash
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000
```

তারপর http://127.0.0.1:8000/health ও http://127.0.0.1:8000/docs

## v4.3.0-এর নতুন জিনিস

- সিগন্যাল: score ৬০ থেকে BUY/SELL, ৭০+ হলে "শক্ত সিগন্যাল"। MTF বিপরীতে থাকলে সিগন্যাল নয়।
- `/market/overview` — Top Gainers/Losers ও নতুন কয়েন (দৈনিক candle বয়স < ৩১ দিন)।
- Paper অটো-ট্রেড: scan-এ BUY/SELL এলে নিজে paper entry (ঝুঁকি 1%, এক কয়েনে একটাই, এক scan-এ সর্বোচ্চ ৫টা), SL/TP ছুঁলে বন্ধ। `/paper/auto` দিয়ে চালু/বন্ধ (ডিফল্ট চালু)। আসল order কখনো নয়।
- `/report/daily` — আজকের সিগন্যাল ও paper ফলাফল (Asia/Dhaka তারিখ)।
- ML অ্যাডভান্স ট্রেনিং: `/ml/train` এখন বড় ১২ কয়েনের ঐতিহাসিক 5m klines থেকে হাজার হাজার নমুনা বানায় (পরের ৯০ মিনিটে +1.5% TP আগে ছুঁলে BUY জয়, -1% SL আগে ছুঁলে হার), walk-forward (সময় অনুযায়ী ভাগ, random নয়) accuracy/precision/recall দেয়। `/ml/stats`-এ বিস্তারিত। Scan কার্ডে `ml_probability` আসে। Accuracy লাভের নিশ্চয়তা নয়।
- সার্ভার জাগিয়ে রাখা: `.github/workflows/keep-alive.yml` প্রতি ১০ মিনিটে `/health` ping করে। হিসাব: Render free মাসে 750 ঘণ্টা; ২৪/৭ জাগা থাকলে মাসে ~720 ঘণ্টা — সীমার ভেতরে, তবে একই অ্যাকাউন্টে অন্য free সার্ভিস চললে ঘণ্টা ভাগ হয়ে যাবে। GitHub-এর schedule মাঝে মাঝে দেরি করতে পারে, তখন সার্ভার ঘুমিয়ে গিয়ে পরের ডাকে জাগবে (~১ মিনিট)।

## v4.5.0-এর নতুন জিনিস — Futures মোড

- সব প্রাসঙ্গিক endpoint-এ `market=spot|futures` query param (ডিফল্ট `spot`, আগের আচরণ অপরিবর্তিত): `/scan`, `/signal/{symbol}`, `/backtest/{symbol}`, `/backtest/multi`, `/backtest/sweep/{symbol}`, `/ml/predict/{symbol}`, `/market/overview`, `/paper/open-from-signal/{symbol}`।
- `market=futures` হলে কয়েনের তালিকা Bitget USDT-Futures থেকে quoteVolume অনুযায়ী — শুধু Futures-এ থাকা কয়েনও আসে (যেমন VVVUSDT, যেটা Spot-এ নেই বলে আগে আসত না)। Candle Bitget থেকে (ব্যর্থ হলে OKX), Binance ফরম্যাটে সাজানো বলে indicators/backtest/ML আগের মতোই চলে।
- Futures সিগন্যালে আসল `funding_rate`, `open_interest` (মান + আগের snapshot-এর সঙ্গে `open_interest_change_pct`; সার্ভার চালুর পর প্রথম দেখায় বদল 0, snapshot প্রায় ৫ মিনিট পরপর নবায়ন হয়), order book imbalance ও long/short ratio থাকে — score-এর funding/OI অংশ আবার সত্যিকারের মান পায়। Taker ratio পাওয়া যায় না বলে neutral 1.0।
- উত্তরে `market` ফিল্ড (`"spot"`/`"futures"`) ও স্পষ্ট `data_source` থাকে: `futures-bitget (Binance Futures আটকানো, দাম প্রায় একই)` বা OKX fallback হলে `futures-okx (...)`।
- `/market/overview?market=futures` — Futures gainers/losers ও নতুন কয়েন (Futures দৈনিক candle বয়স < ৩১ দিন; বেশি volume-এর প্রথম ৬০টা যাচাই)।
- `/health`-এ version 4.5.0 ও `futures` অংশে ডেটার অবস্থা (শেষ সফল উৎস, শেষ সফল সময়, শেষ error, universe-এর কয়েন সংখ্যা)।
- Paper অটো-ট্রেড আগের মতোই scan ফলাফলে চলে — Futures scan-এ BUY/SELL এলেও paper entry হবে। আসল order কখনো নয়।
- উদাহরণ: `/signal/VVVUSDT?interval=5m&market=futures`, `/scan?interval=15m&universe_limit=10&market=futures`
