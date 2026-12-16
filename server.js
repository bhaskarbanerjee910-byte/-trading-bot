
require("dotenv").config();

const express = require("express");
const path = require("path");
const fs = require("fs");
const https = require("https");
const { SmartAPI, WebSocketV2 } = require("smartapi-javascript");
const { authenticator } = require("otplib");

const app = express();
app.use(express.json({ limit: "100kb" }));
app.use(express.static(path.join(__dirname, "public")));

const PORT = Number(process.env.PORT) || 3000;
const PAPER_ONLY = true;

const MARKETS = {
  NIFTY: { name: "NIFTY 50", exchange: "NSE", exchangeType: 1, token: "99926000" },
  BANKNIFTY: { name: "BANK NIFTY", exchange: "NSE", exchangeType: 1, token: "99926009" },
  SENSEX: { name: "SENSEX", exchange: "BSE", exchangeType: 3, token: "99919000" }
};

let smartApi = null;
let socket = null;
let jwtToken = null;
let feedToken = null;
let connected = false;
let lastError = null;
let lastUpdate = null;
let instruments = [];
let ticks = {};
let candles = {};
let signals = {};
let paperBalance = 50000;
let paperPositions = [];
let paperHistory = [];

for (const key of Object.keys(MARKETS)) {
  ticks[key] = null;
  candles[key] = [];
  signals[key] = { signal: "WAIT", reason: "Waiting for live data" };
}

function number(value) {
  const n = Number(value);
  return Number.isFinite(n) ? n : 0;
}

function downloadInstrumentMaster() {
  return new Promise((resolve, reject) => {
    https.get(
      "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json",
      response => {
        let data = "";
        response.on("data", chunk => data += chunk);
        response.on("end", () => {
          try {
            instruments = JSON.parse(data);
            resolve(instruments.length);
          } catch (error) {
            reject(error);
          }
        });
      }
    ).on("error", reject);
  });
}

function addCandle(symbol, price) {
  if (!price || price <= 0) return;

  const now = Math.floor(Date.now() / 60000) * 60000;
  const list = candles[symbol];

  let current = list[list.length - 1];

  if (!current || current.time !== now) {
    current = {
      time: now,
      open: price,
      high: price,
      low: price,
      close: price
    };
    list.push(current);
  } else {
    current.high = Math.max(current.high, price);
    current.low = Math.min(current.low, price);
    current.close = price;
  }

  if (list.length > 500) list.shift();

  signals[symbol] = calculateSignal(list);
}

function ema(values, period) {
  if (values.length < period) return null;

  const multiplier = 2 / (period + 1);
  let result = values.slice(0, period)
    .reduce((a, b) => a + b, 0) / period;

  for (let i = period; i < values.length; i++) {
    result = (values[i] - result) * multiplier + result;
  }

  return result;
}

function calculateRSI(values, period = 14) {
  if (values.length <= period) return null;

  let gains = 0;
  let losses = 0;

  for (let i = values.length - period; i < values.length; i++) {
    const change = values[i] - values[i - 1];
    if (change > 0) gains += change;
    else losses += Math.abs(change);
  }

  if (losses === 0) return 100;

  const rs = gains / losses;
  return 100 - (100 / (1 + rs));
}

function calculateSignal(list) {
  if (!list || list.length < 55) {
    return {
      signal: "WAIT",
      strength: 0,
      reason: "Need at least 55 candles"
    };
  }

  const closes = list.map(c => c.close);

  const e9 = ema(closes, 9);
  const e21 = ema(closes, 21);
  const e50 = ema(closes, 50);
  const rsi = calculateRSI(closes, 14);

  if (e9 === null || e21 === null || e50 === null || rsi === null) {
    return { signal: "WAIT", reason: "Indicator calculation pending" };
  }

  let score = 0;
  const reasons = [];

  if (e9 > e21) {
    score++;
    reasons.push("EMA 9 above EMA 21");
  } else {
    score--;
    reasons.push("EMA 9 below EMA 21");
  }

  if (e21 > e50) {
    score++;
    reasons.push("EMA 21 above EMA 50");
  } else {
    score--;
    reasons.push("EMA 21 below EMA 50");
  }

  const last = closes[closes.length - 1];
  const previous = closes[closes.length - 2];

  if (last > e9) {
    score++;
    reasons.push("Price above EMA 9");
  } else {
    score--;
    reasons.push("Price below EMA 9");
  }

  if (last > previous) score++;
  else score--;

  if (rsi >= 50 && rsi <= 70) {
    score++;
    reasons.push("RSI bullish zone");
  } else if (rsi < 45) {
    score--;
    reasons.push("RSI weak");
  }

  let signal = "WAIT";

  if (score >= 4) signal = "STRONG BUY";
  else if (score >= 2) signal = "BUY";
  else if (score <= -4) signal = "STRONG SELL";
  else if (score <= -2) signal = "SELL";

  return {
    signal,
    strength: Math.round(Math.abs(score) / 5 * 100),
    score,
    rsi: Number(rsi.toFixed(2)),
    ema9: Number(e9.toFixed(2)),
    ema21: Number(e21.toFixed(2)),
    ema50: Number(e50.toFixed(2)),
    price: last,
    reasons
  };
}

function parseTick(data) {
  if (!data) return null;

  if (Array.isArray(data)) {
    for (const item of data) {
      const result = parseTick(item);
      if (result) return result;
    }
    return null;
  }

  const token = String(data.token || data.symbolToken || "");
  let price = number(
    data.last_traded_price ??
    data.lastTradedPrice ??
    data.ltp ??
    data.close
  );

  if (price > 100000) price = price / 100;

  return token && price > 0 ? { token, price } : null;
}

function handleTick(message) {
  const parsed = parseTick(message);
  if (!parsed) return;

  for (const [symbol, market] of Object.entries(MARKETS)) {
    if (parsed.token === market.token) {
      ticks[symbol] = {
        price: parsed.price,
        time: Date.now()
      };

      lastUpdate = Date.now();
      addCandle(symbol, parsed.price);
    }
  }
}

async function loginAngelOne() {
  const apiKey = process.env.ANGEL_API_KEY;
  const clientCode = process.env.ANGEL_CLIENT_ID || process.env.ANGEL_CLIENT_CODE;
  const password = process.env.ANGEL_PASSWORD || process.env.ANGEL_PIN;
  const totpSecret = process.env.ANGEL_TOTP_SECRET;

  if (!apiKey || !clientCode || !password || !totpSecret) {
    throw new Error("Angel One environment variables are missing");
  }

  smartApi = new SmartAPI({ api_key: apiKey });

  const otp = authenticator.generate(totpSecret);

  const login = await smartApi.generateSession(
    clientCode,
    password,
    otp
  );

  if (!login || !login.data || !login.data.jwtToken) {
    throw new Error("Angel One login failed");
  }

  jwtToken = login.data.jwtToken;
  feedToken = login.data.feedToken;

  return true;
}

function connectSocket() {
  if (!smartApi || !jwtToken || !feedToken) {
    throw new Error("Login required before WebSocket connection");
  }

  socket = new WebSocketV2({
    jwttoken: jwtToken,
    apikey: process.env.ANGEL_API_KEY,
    clientcode: process.env.ANGEL_CLIENT_ID || process.env.ANGEL_CLIENT_CODE,
    feedtype: feedToken
  });

  socket.connect();

  socket.on("tick", handleTick);
  socket.on("data", handleTick);

  socket.on("error", error => {
    lastError = error.message || String(error);
    connected = false;
  });

  socket.on("open", () => {
    connected = true;
    lastError = null;

    const tokens = Object.entries(MARKETS).map(([symbol, market]) => ({
      exchangeType: market.exchangeType,
      tokens: [market.token]
    }));

    socket.subscribe("aaradhya_live", 1, tokens);
  });

  socket.on("close", () => {
    connected = false;
  });
}

app.get("/api/health", (req, res) => {
  res.json({
    ok: true,
    app: "AARADHYA TRADING BOT",
    version: "V16",
    mode: "PAPER_TRADING",
    realOrdersEnabled: false,
    timestamp: Date.now()
  });
});

app.get("/api/status", (req, res) => {
  res.json({
    app: "AARADHYA TRADING BOT",
    version: "V16",
    mode: "PAPER_TRADING",
    realOrdersEnabled: false,
    angelOne: Boolean(jwtToken),
    websocket: connected,
    lastError,
    lastUpdate,
    markets: MARKETS
  });
});

app.get("/api/markets", (req, res) => {
  const result = {};

  for (const symbol of Object.keys(MARKETS)) {
    result[symbol] = {
      ...MARKETS[symbol],
      tick: ticks[symbol],
      signal: signals[symbol],
      candles: candles[symbol]
    };
  }

  res.json(result);
});

app.get("/api/candles/:symbol", (req, res) => {
  const symbol = req.params.symbol.toUpperCase();

  if (!MARKETS[symbol]) {
    return res.status(404).json({ error: "Unknown market" });
  }

  res.json({
    symbol,
    candles: candles[symbol],
    signal: signals[symbol]
  });
});

app.get("/api/signals", (req, res) => {
  res.json(signals);
});

app.get("/api/paper", (req, res) => {
  res.json({
    mode: "PAPER_TRADING",
    balance: paperBalance,
    positions: paperPositions,
    history: paperHistory
  });
});

app.post("/api/paper/buy", (req, res) => {
  const symbol = String(req.body.symbol || "").toUpperCase();
  const quantity = Math.floor(number(req.body.quantity));
  const price = number(ticks[symbol]?.price);

  if (!MARKETS[symbol]) {
    return res.status(400).json({ error: "Invalid symbol" });
  }

  if (!price || !quantity || quantity < 1) {
    return res.status(400).json({ error: "Valid live price and quantity required" });
  }

  const cost = price * quantity;

  if (cost > paperBalance) {
    return res.status(400).json({ error: "Insufficient paper balance" });
  }

  paperBalance -= cost;

  const position = {
    id: Date.now(),
    symbol,
    quantity,
    entryPrice: price,
    time: new Date().toISOString()
  };

  paperPositions.push(position);
  paperHistory.unshift({ ...position, action: "PAPER BUY" });

  res.json({
    success: true,
    mode: "PAPER_TRADING",
    balance: paperBalance,
    position
  });
});

app.post("/api/paper/sell", (req, res) => {
  const id = number(req.body.id);
  const position = paperPositions.find(p => p.id === id);

  if (!position) {
    return res.status(404).json({ error: "Paper position not found" });
  }

  const price = number(ticks[position.symbol]?.price);

  if (!price) {
    return res.status(400).json({ error: "Live price unavailable" });
  }

  const proceeds = price * position.quantity;
  const pnl = (price - position.entryPrice) * position.quantity;

  paperBalance += proceeds;
  paperPositions = paperPositions.filter(p => p.id !== id);

  paperHistory.unshift({
    ...position,
    action: "PAPER SELL",
    exitPrice: price,
    pnl,
    exitTime: new Date().toISOString()
  });

  res.json({
    success: true,
    mode: "PAPER_TRADING",
    balance: paperBalance,
    pnl
  });
});

app.get("/api/live-stream", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");

  res.write("data: " + JSON.stringify({
    status: "connected",
    mode: "PAPER_TRADING"
  }) + "\n\n");

  const timer = setInterval(() => {
    res.write("data: " + JSON.stringify({
      ticks,
      signals,
      connected,
      lastUpdate
    }) + "\n\n");
  }, 1000);

  req.on("close", () => clearInterval(timer));
});

app.post("/api/reconnect", async (req, res) => {
  try {
    await loginAngelOne();
    connectSocket();

    res.json({ success: true, message: "Reconnect requested" });
  } catch (error) {
    lastError = error.message;
    res.status(500).json({ error: error.message });
  }
});

// Real order endpoint is intentionally unavailable.
app.post("/api/order", (req, res) => {
  res.status(403).json({
    success: false,
    message: "Real trading is disabled. Paper trading only."
  });
});

app.get("*", (req, res) => {
  res.sendFile(path.join(__dirname, "public", "index.html"));
});

async function start() {
  app.listen(PORT, () => {
    console.log(`AARADHYA TRADING BOT V16 running on ${PORT}`);
    console.log("PAPER TRADING ONLY - REAL ORDERS DISABLED");
  });

  try {
    await downloadInstrumentMaster();
    await loginAngelOne();
    connectSocket();
    console.log("Angel One connection initialized");
  } catch (error) {
    lastError = error.message;
    console.error("Startup connection issue:", lastError);
  }
}

start();
