import requests
import time
import json
import re
from datetime import datetime, timedelta
import pytz
from collections import deque

# ─── CONFIG ───────────────────────────────────────────────────
TOKENS = [
    "53aba29e-f984-4519-ade3-b1ee96d671e5",
    "19b205e6-d798-4bfd-b3b8-45561a63e14a"
]

BASE_URL = "https://api.tradetron.tech/api"

WEBHOOK_URLS = [
    ("https://script.google.com/macros/s/AKfycbxqQs82czwaOURkKu3g5B2htSueBbNk8L823VlGtz3Drp7qhQ3G_g1X__cL7vQNcIvd/exec", "1"),
    ("https://script.google.com/macros/s/AKfycbwE-tPs3uS5bwMJzC78u5t_EEvuVZlNrcotT0Y68fxe4IxQuj6RdZI35UXUoMGEedKaPw/exec", "2"),
]

RETRY_LIMIT = 2
POLL_INTERVAL = 3
RESET_AFTER = 300
VALID_WINDOW_MINUTES = 10

IST = pytz.timezone("Asia/Kolkata")

sent_tickers = {}
blacklist_today = set()
current_day = datetime.now(IST).date()

queue = deque()
token_index = 0

session = requests.Session()
adapter = requests.adapters.HTTPAdapter(pool_connections=10, pool_maxsize=10)
session.mount("https://", adapter)


# ──────────────────────────────────────────────────────────────
def extract_json(text):
    match = re.search(r'(\{.*\})', text)
    if match:
        try:
            return json.loads(match.group(1))
        except:
            return None
    return None


def validate_signal_datetime(stock, data):
    date_str = data.get("triggered_date")
    time_str = data.get("triggered_at")

    print(f"🔎 Checking {stock} | Date: {date_str} | Time: {time_str}")

    if not date_str or not time_str:
        print(f"❌ {stock} rejected — missing date/time")
        return False

    try:
        signal_dt = datetime.strptime(
            f"{date_str} {time_str}",
            "%Y-%m-%d %I:%M %p"
        )
        signal_dt = IST.localize(signal_dt)
    except Exception:
        print(f"❌ {stock} rejected — invalid datetime format")
        return False

    now = datetime.now(IST)

    if signal_dt.date() != now.date():
        print(f"❌ {stock} rejected — not today")
        return False

    if signal_dt > now:
        print(f"❌ {stock} rejected — future timestamp")
        return False

    if now - signal_dt > timedelta(minutes=VALID_WINDOW_MINUTES):
        print(f"❌ {stock} rejected — older than 10 mins")
        return False

    print(f"✅ {stock} datetime valid")
    return True


def fetch_webhooks():
    for url, signal_value in WEBHOOK_URLS:
        try:
            r = session.get(url, timeout=(3, 5))
            if r.status_code != 200:
                continue

            data = extract_json(r.text.strip())
            if not data:
                continue

            stocks = data.get("stocks", "")
            for stock in stocks.split(","):
                stock = stock.strip()

                if (
                    stock
                    and stock not in sent_tickers
                    and stock not in blacklist_today
                    and validate_signal_datetime(stock, data)
                ):
                    queue.append((stock, signal_value, 0))

        except requests.RequestException:
            continue


def send_signal(ticker, value, retry):
    global token_index

    token = TOKENS[token_index % len(TOKENS)]
    token_index += 1

    payload = {
        "auth-token": token,
        "key": ticker,
        "value": value
    }

    try:
        r = session.post(BASE_URL, json=payload, timeout=(3, 5))
        if r.status_code == 200 and "rate limit" not in r.text.lower():
            print(f"🚀 Sent {ticker} = {value}")
            sent_tickers[ticker] = time.time()
            return
    except requests.RequestException:
        pass

    if retry < RETRY_LIMIT:
        queue.append((ticker, value, retry + 1))
    else:
        print(f"❌ Dropped {ticker}")


# ──────────────────────────────────────────────────────────────
print("🚀 Windows Stable Listener Started")

while True:
    try:
        print("💓", datetime.now(IST).strftime("%H:%M:%S"))

        # Reset blacklist on new day
        today = datetime.now(IST).date()
        if today != current_day:
            blacklist_today.clear()
            current_day = today
            print("🆕 New day detected — blacklist cleared")

        fetch_webhooks()

        while queue:
            ticker, value, retry = queue.popleft()
            send_signal(ticker, value, retry)

        # Reset after 5 minutes
        now_ts = time.time()
        for ticker in list(sent_tickers.keys()):
            if now_ts - sent_tickers[ticker] >= RESET_AFTER:
                token = TOKENS[token_index % len(TOKENS)]
                token_index += 1
                try:
                    session.post(
                        BASE_URL,
                        json={
                            "auth-token": token,
                            "key": ticker,
                            "value": "0"
                        },
                        timeout=(3, 5)
                    )
                    print(f"🔄 Reset {ticker}")
                    blacklist_today.add(ticker)
                except:
                    pass
                del sent_tickers[ticker]

        time.sleep(POLL_INTERVAL)

    except Exception as e:
        print("🔥 Loop recovered:", e)
        time.sleep(2)
