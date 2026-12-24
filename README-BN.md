# CYBER SHR Signal Server — Render-এ বসানো

CYBER SHR 1K Signal Engine V4-এর backend সার্ভার। Binance Futures-এর public ডেটা দিয়ে scan, BUY/SELL/WAIT সিগন্যাল, backtest, paper trading আর ML feature-এর কাজ করে।

## সৎ সীমা

- এটা **research/paper tool** — আসল টাকায় order পাঠায় না, API key লাগে না, key বসানোর জায়গাও নেই।
- সিগন্যালের score লাভের নিশ্চয়তা নয়। আসল টাকার আগে paper trading আর out-of-sample যাচাই দরকার।
- Render ফ্রি প্ল্যানে ১৫ মিনিট কেউ না ডাকলে সার্ভার ঘুমিয়ে যায়; পরের ডাকে জাগতে প্রায় ১ মিনিট লাগতে পারে।
- ফ্রি প্ল্যানে স্থায়ী ডিস্ক নেই — সার্ভার restart/ঘুম থেকে জাগলে history, paper ledger আর ML feature-এর ডেটাবেস মুছে নতুন করে শুরু হতে পারে।
- Binance কোনো অঞ্চল থেকে 451 দিলে scan-এ error JSON আসবে, সার্ভার ভেঙে পড়বে না।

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
