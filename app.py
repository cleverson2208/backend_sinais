
# app.py - Versão Profissional Atualizada
import os
import asyncio
import json
from datetime import datetime, timezone
from collections import defaultdict, deque
import numpy as np
import pandas as pd
import websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from pydantic import BaseModel

FINNHUB_API_KEY = os.getenv("FINNHUB_API_KEY", "YOUR_FINNHUB_KEY_HERE")
FINNHUB_SOCKET = f"wss://ws.finnhub.io?token={FINNHUB_API_KEY}"

DEFAULT_ASSETS = ["OANDA:EUR_USD", "OANDA:GBP_USD", "BINANCE:BTCUSDT", "BINANCE:ETHUSDT"]

CANDLE_TF_SECONDS = 60
MAX_CANDLES = 500

app = FastAPI(title="Motor de Análise - Versão Profissional")

candles_store = defaultdict(lambda: deque(maxlen=MAX_CANDLES))
latest_signals = {}
connected_clients = set()

def sma(series, period):
    return series.rolling(period).mean()

def rsi(series, period=14):
    delta = series.diff()
    up = delta.clip(lower=0)
    down = -1 * delta.clip(upper=0)
    ma_up = up.rolling(period).mean()
    ma_down = down.rolling(period).mean()
    rs = ma_up / ma_down
    return 100 - (100 / (1 + rs))

def macd(series):
    ema_fast = series.ewm(span=12, adjust=False).mean()
    ema_slow = series.ewm(span=26, adjust=False).mean()
    macd_line = ema_fast - ema_slow
    signal_line = macd_line.ewm(span=9, adjust=False).mean()
    return macd_line, signal_line, macd_line - signal_line

def get_minute(ts):
    return int(ts - (ts % CANDLE_TF_SECONDS))

def upsert_candle(asset, ts, price):
    minute = get_minute(ts)
    deq = candles_store[asset]
    if len(deq) == 0 or deq[-1]["minute"] != minute:
        deq.append({"minute":minute,"open":price,"high":price,"low":price,"close":price})
    else:
        c = deq[-1]
        c["high"] = max(c["high"], price)
        c["low"] = min(c["low"], price)
        c["close"] = price

def analyze(asset):
    deq = candles_store[asset]
    if len(deq) < 20:
        return None
    df = pd.DataFrame(list(deq))
    df["sma20"] = sma(df["close"], 20)
    df["sma50"] = sma(df["close"], 50)
    df["rsi"] = rsi(df["close"])
    df["macd"], df["macd_signal"], df["macd_hist"] = macd(df["close"])
    last = df.iloc[-1]
    signal = "WAIT"
    if last["sma20"] > last["sma50"] and last["macd"] > last["macd_signal"]:
        signal = "CALL"
    elif last["sma20"] < last["sma50"] and last["macd"] < last["macd_signal"]:
        signal = "PUT"
    latest_signals[asset] = {"signal":signal,"close":last["close"],"time":last["minute"]}
    return latest_signals[asset]

async def broadcast(payload):
    to_remove = []
    for ws in connected_clients:
        try:
            await ws.send_json(payload)
        except:
            to_remove.append(ws)
    for r in to_remove:
        connected_clients.remove(r)

async def ws_loop():
    try:
        async with websockets.connect(FINNHUB_SOCKET) as ws:
            for sym in DEFAULT_ASSETS:
                await ws.send(json.dumps({"type":"subscribe","symbol":sym}))
                await asyncio.sleep(0.1)
            async for msg in ws:
                data = json.loads(msg)
                if "data" in data:
                    for t in data["data"]:
                        price = float(t["p"])
                        asset = t["s"]
                        ts = int(t["t"]/1000)
                        upsert_candle(asset, ts, price)
                        a = analyze(asset)
                        if a:
                            await broadcast({"asset":asset,"signal":a})
    except Exception as e:
        print("WS error:", e)

@app.on_event("startup")
async def start():
    asyncio.create_task(ws_loop())

@app.websocket("/ws")
async def ws_endpoint(websocket: WebSocket):
    await websocket.accept()
    connected_clients.add(websocket)
    try:
        while True:
            await websocket.receive_text()
    except:
        connected_clients.discard(websocket)

@app.get("/signals")
def all_signals():
    return latest_signals
