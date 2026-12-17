# بسته deploy لابی MK9 روی Render Free

این بسته سرور لابی سازگار MK9 by Lauta است؛ فایل بازی داخلش نیست.

## تنظیمات آماده

- Region: Frankfurt
- Plan: Free
- Start: `python lobby_server.py`
- سرور از `PORT` محیط Render استفاده و روی `0.0.0.0` گوش می‌دهد.
- Health: `/health`
- ICE: `/ice` (فعلاً فقط STUN عمومی Cloudflare؛ TURN ندارد)
- Lobby: `/lobby?game=mk9pc`

## deploy

1. در Render ثبت‌نام/ورود با حساب خودتان انجام شود؛ کارت برای Free لازم نیست.
2. این پوشه را در یک Git repository بگذارید یا از Blueprint استفاده کنید.
3. در Render: **New + → Blueprint** و repository را انتخاب کنید؛ `render.yaml` منطقه فرانکفورت و پلن Free را مشخص کرده است.
4. اگر Blueprint استفاده نشد: **New + → Web Service**، Runtime را Python، Region را Frankfurt و Instance را Free انتخاب کنید؛ Build Command و Start Command بالا را وارد کنید.
5. بعد از deploy، آدرس سرویس مثل `https://mk9-lobby-erfan.onrender.com` می‌شود.

## تست بعد از deploy

```text
https://<service>.onrender.com/health
https://<service>.onrender.com/ice
wss://<service>.onrender.com/lobby?game=mk9pc
```

اول `/health` را باز کنید تا سرویس خوابیده بیدار شود؛ Render Free بعد از ۱۵ دقیقه بی‌ترافیکی می‌خوابد و بیدارشدن حدود یک دقیقه طول می‌کشد.

فقط بعد از پاس‌شدن تست از شبکه ایران بدون فیلترشکن، در `mk9.toml` با بکاپ این مقدار گذاشته شود:

```toml
mk9_lobby_url = "wss://<service>.onrender.com/lobby?game=mk9pc"
```

## محدودیت

- این لابی فقط بازیکن‌ها را پیدا و پیام شروع اتصال ICE را relay می‌کند؛ مبارزه مستقیم P2P است.
- TURN ندارد؛ اگر NAT یکی از بازیکن‌ها سخت باشد، ممکن است مبارزه وصل نشود.
- برای لابی عمومی همیشگی، خواب Render Free مناسب نیست.
