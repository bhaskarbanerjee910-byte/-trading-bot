
require("dotenv").config();

const express = require("express");
const path = require("path");
const { SmartAPI, WebSocketV2 } = require("smartapi-javascript");
const { authenticator } = require("otplib");

const app = express();
app.use(express.json({ limit: "100kb" }));
app.use(express.static(path.join(__dirname, "public")));

const PORT = Number(process.env.PORT) || 3000;
const VERSION = "V17";

const MARKETS = {
  NIFTY: {
    name: "NIFTY 50",
    exchange: "NSE",
    exchangeType: 1,
    token: "99926000"
  },
  BANKNIFTY: {
    name: "BANK NIFTY",
    exchange: "NSE",
    exchangeType: 1,
    token: "99926009"
  },
  SENSEX: {
    name: "SENSEX",
    exchange: "BSE",
    exchangeType: 3,
    token: "99919000"
  }
};

let smartApi = null;
let socket = null;

let jwtToken = null;
let feedToken = null;

let connected = false;
let lastError = null;
let lastUpdate = null;

let paperBalance = 50000;
let paperPositions = [];
let paperHistory = [];

const ticks = {};
const candles = {};
const signals = {};

for (const symbol of Object.keys(MARKETS)) {
  ticks[symbol] = null;
  candles[symbol] = [];
  signals[symbol] = {
    signal: "WAIT",
    strength: 0,
    reason: "Waiting for market data"
  };
}

// ------------------------------
// HELPERS
// ------------------------------

function safeNumber(value) {
  const n = Number(value);
  return Number.isFinite(n) ? n : 0;
}

function istDate(date) {
  return new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23"
  }).format(date).replace(",", "");
}

function parseTime(value) {
  const time = new Date(value).getTime();
  return Number.isFinite(time)
    ? Math.floor(time / 1000)
    : null;
}

// ------------------------------
// INDICATORS
// ------------------------------

function calculateEMA(values, period) {
  if (values.length < period) return null;

  const multiplier = 2 / (period + 1);

  let result = values
    .slice(0, period)
    .reduce((a, b) => a + b, 0) / period;

  for (let i = period; i < values.length; i++) {
    result =
      (values[i] - result) * multiplier + result;
  }

  return result;
}

function calculateRSI(values, period = 14) {
  if (values.length <= period) return null;

  let gains = 0;
  let losses = 0;

  for (
    let i = values.length - period;
    i < values.length;
    i++
  ) {
    const change = values[i] - values[i - 1];

    if (change > 0) gains += change;
    else losses += Math.abs(change);
  }

  if (losses === 0) return 100;

  const rs = gains / losses;

  return 100 - 100 / (1 + rs);
}

function calculateSignal(list) {
  if (!list || list.length < 55) {
    return {
      signal: "WAIT",
      strength: 0,
      reason: "Waiting for 55 candles"
    };
  }

  const closes = list.map(c => c.close);

  const ema9 = calculateEMA(closes, 9);
  const ema21 = calculateEMA(closes, 21);
  const ema50 = calculateEMA(closes, 50);
  const rsi = calculateRSI(closes, 14);

  if (
    ema9 === null ||
    ema21 === null ||
    ema50 === null ||
    rsi === null
  ) {
    return {
      signal: "WAIT",
      strength: 0,
      reason: "Indicators calculating"
    };
  }

  const price = closes[closes.length - 1];
  const previous = closes[closes.length - 2];

  let score = 0;
  const reasons = [];

  if (ema9 > ema21) {
    score++;
    reasons.push("EMA 9 above EMA 21");
  } else {
    score--;
    reasons.push("EMA 9 below EMA 21");
  }

  if (ema21 > ema50) {
    score++;
    reasons.push("EMA 21 above EMA 50");
  } else {
    score--;
    reasons.push("EMA 21 below EMA 50");
  }

  if (price > ema9) {
    score++;
    reasons.push("Price above EMA 9");
  } else {
    score--;
    reasons.push("Price below EMA 9");
  }

  if (price > previous) {
    score++;
    reasons.push("Latest candle rising");
  } else {
    score--;
    reasons.push("Latest candle falling");
  }

  if (rsi >= 50 && rsi <= 70) {
    score++;
    reasons.push("RSI bullish range");
  } else if (rsi < 45) {
    score--;
    reasons.push("RSI weak range");
  }

  let signal = "WAIT";

  if (score >= 4) signal = "STRONG BUY";
  else if (score >= 2) signal = "BUY";
  else if (score <= -4) signal = "STRONG SELL";
  else if (score <= -2) signal = "SELL";

  return {
    signal,
    score,
    strength: Math.round(Math.abs(score) / 5 * 100),
    price,
    ema9: Number(ema9.toFixed(2)),
    ema21: Number(ema21.toFixed(2)),
    ema50: Number(ema50.toFixed(2)),
    rsi: Number(rsi.toFixed(2)),
    reasons
  };
}

// ------------------------------
// CANDLE MANAGEMENT
// ------------------------------

function updateSignal(symbol) {
  signals[symbol] = calculateSignal(candles[symbol]);
}

function addCandle(symbol, price, timestamp = Date.now()) {
  if (!MARKETS[symbol] || !price || price <= 0) return;

  const minute = Math.floor(timestamp / 60000) * 60;

  const list = candles[symbol];
  let current = list[list.length - 1];

  if (!current || current.time !== minute) {
    current = {
      time: minute,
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

  if (list.length > 1500) list.shift();

  updateSignal(symbol);
}

function mergeHistorical(symbol, rows) {
  if (!Array.isArray(rows)) return;

  const map = new Map();

  for (const row of rows) {
    if (!Array.isArray(row) || row.length < 5) continue;

    const time = parseTime(row[0]);

    if (!time) continue;

    const candle = {
      time,
      open: safeNumber(row[1]),
      high: safeNumber(row[2]),
      low: safeNumber(row[3]),
      close: safeNumber(row[4])
    };

    if (
      candle.open <= 0 ||
      candle.high <= 0 ||
      candle.low <= 0 ||
      candle.close <= 0
    ) continue;

    map.set(time, candle);
  }

  // Keep newer live candles too.
  for (const candle of candles[symbol]) {
    map.set(candle.time, candle);
  }

  candles[symbol] = Array.from(map.values())
    .sort((a, b) => a.time - b.time)
    .slice(-1500);

  updateSignal(symbol);
}

// ------------------------------
// HISTORICAL DATA
// ------------------------------

async function loadHistorical(symbol) {
  if (!smartApi) return;

  const market = MARKETS[symbol];

  const now = new Date();
  const from = new Date(Date.now() - 2 * 24 * 60 * 60 * 1000);

  const params = {
    exchange: market.exchange,
    symboltoken: market.token,
    interval: "ONE_MINUTE",
    fromdate: istDate(from),
    todate: istDate(now)
  };

  try {
    const result = await smartApi.getCandleData(params);

    if (result && result.status && Array.isArray(result.data)) {
      mergeHistorical(symbol, result.data);

      console.log(
        "[INDICATOR HISTORY]",
        symbol,
        result.data.length,
        "ONE_MINUTE candles"
      );
    } else {
      console.log(
        "[HISTORY RESPONSE]",
        symbol,
        result?.message || "No candle data"
      );
    }
  } catch (error) {
    console.error(
      "[HISTORY ERROR]",
      symbol,
      error.message || error
    );
  }
}

async function loadAllHistorical() {
  for (const symbol of Object.keys(MARKETS)) {
    await loadHistorical(symbol);
    await new Promise(resolve => setTimeout(resolve, 500));
  }
}

// ------------------------------
// LIVE TICK
// ------------------------------

function parseTick(data) {
  if (!data) return null;

  if (Array.isArray(data)) {
    for (const item of data) {
      const parsed = parseTick(item);
      if (parsed) return parsed;
    }
    return null;
  }

  const token = String(
    data.token ||
    data.symbolToken ||
    ""
  );

  let price = safeNumber(
    data.last_traded_price ??
    data.lastTradedPrice ??
    data.ltp ??
    data.close
  );

  // Angel One prices are commonly sent in paise.
  if (price > 100000) {
    price = price / 100;
  }

  if (!token || price <= 0) return null;

  return {
    token,
    price,
    timestamp: safeNumber(data.exchange_timestamp) || Date.now()
  };
}

function handleTick(data) {
  const parsed = parseTick(data);
  if (!parsed) return;

  for (const [symbol, market] of Object.entries(MARKETS)) {
    if (parsed.token !== market.token) continue;

    ticks[symbol] = {
      price: parsed.price,
      time: Date.now()
    };

    lastUpdate = Date.now();

    addCandle(symbol, parsed.price);

    console.log(
      "[LIVE PRICE]",
      symbol,
      parsed.price
    );
  }
}

// ------------------------------
// ANGEL ONE LOGIN
// ------------------------------

async function loginAngelOne() {
  const apiKey = process.env.ANGEL_API_KEY;

  const clientCode =
    process.env.ANGEL_CLIENT_ID ||
    process.env.ANGEL_CLIENT_CODE;

  const password =
    process.env.ANGEL_PASSWORD ||
    process.env.ANGEL_PIN;

  const totpSecret = process.env.ANGEL_TOTP_SECRET;

  if (!apiKey || !clientCode || !password || !totpSecret) {
    throw new Error("Angel One environment variables missing");
  }

  smartApi = new SmartAPI({
    api_key: apiKey
  });

  const otp = authenticator.generate(totpSecret);

  const login = await smartApi.generateSession(
    clientCode,
    password,
    otp
  );

  if (
    !login ||
    !login.data ||
    !login.data.jwtToken
  ) {
    throw new Error(
      login?.message || "Angel One login failed"
    );
  }

  jwtToken = login.data.jwtToken;

  feedToken =
    login.data.feedToken ||
    (typeof smartApi.getfeedToken === "function"
      ? smartApi.getfeedToken()
      : null);

  if (!feedToken) {
    throw new Error("Angel One feed token unavailable");
  }

  console.log("[ANGEL LOGIN SUCCESS]");

  return true;
}

// ------------------------------
// WEBSOCKET V2
// ------------------------------

async function connectSocket() {
  if (!jwtToken || !feedToken) {
    throw new Error("Angel One login required");
  }

  if (socket) {
    try {
      socket.close();
    } catch (error) {
      console.log("Previous socket close:", error.message);
    }
  }

  const clientCode =
    process.env.ANGEL_CLIENT_ID ||
    process.env.ANGEL_CLIENT_CODE;

  socket = new WebSocketV2({
    jwttoken: jwtToken,
    apikey: process.env.ANGEL_API_KEY,
    clientcode: clientCode,
    feedtype: feedToken
  });

  socket.on("tick", handleTick);

  socket.on("error", error => {
    connected = false;

    lastError =
      error?.message || String(error);

    console.error(
      "[WEBSOCKET ERROR]",
      lastError
    );
  });

  try {
    await socket.connect();

    connected = true;
    lastError = null;

    console.log("[WEBSOCKET CONNECTED]");

    const subscriptions = [
      {
        correlationID: "aaradhya_NIFTY",
        action: 1,
        mode: 1,
        exchangeType: 1,
        tokens: ["99926000"]
      },
      {
        correlationID: "aaradhya_BANKNIFTY",
        action: 1,
        mode: 1,
        exchangeType: 1,
        tokens: ["99926009"]
      },
      {
        correlationID: "aaradhya_SENSEX",
        action: 1,
        mode: 1,
        exchangeType: 3,
        tokens: ["99919000"]
      }
    ];

    for (const request of subscriptions) {
      socket.fetchData(request);

      console.log(
        "[SUBSCRIPTION SENT]",
        request.correlationID
      );
    }

  } catch (error) {
    connected = false;

    lastError =
      error?.message || String(error);

    console.error(
      "[WEBSOCKET CONNECTION FAILED]",
      lastError
    );

    throw error;
  }
}

// ------------------------------
// API ROUTES
// ------------------------------

app.get("/api/health", (req, res) => {
  res.json({
    ok: true,
    app: "AARADHYA TRADING BOT",
    version: VERSION,
    mode: "PAPER_TRADING",
    realOrdersEnabled: false,
    timestamp: Date.now()
  });
});

app.get("/api/status", (req, res) => {
  res.json({
    app: "AARADHYA TRADING BOT",
    version: VERSION,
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
    return res.status(404).json({
      error: "Unknown market"
    });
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

// ------------------------------
// PAPER BUY
// ------------------------------

app.post("/api/paper/buy", (req, res) => {
  const symbol = String(
    req.body.symbol || ""
  ).toUpperCase();

  const quantity = Math.floor(
    safeNumber(req.body.quantity)
  );

  const price = safeNumber(
    ticks[symbol]?.price
  );

  if (!MARKETS[symbol]) {
    return res.status(400).json({
      error: "Invalid symbol"
    });
  }

  if (!price || quantity < 1) {
    return res.status(400).json({
      error: "Live price or valid quantity unavailable"
    });
  }

  const cost = price * quantity;

  if (cost > paperBalance) {
    return res.status(400).json({
      error: "Insufficient paper balance"
    });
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

  paperHistory.unshift({
    ...position,
    action: "PAPER BUY"
  });

  res.json({
    success: true,
    mode: "PAPER_TRADING",
    balance: paperBalance,
    position
  });
});

// ------------------------------
// PAPER SELL
// ------------------------------

app.post("/api/paper/sell", (req, res) => {
  const id = safeNumber(req.body.id);

  const position = paperPositions.find(
    item => item.id === id
  );

  if (!position) {
    return res.status(404).json({
      error: "Paper position not found"
    });
  }

  const price = safeNumber(
    ticks[position.symbol]?.price
  );

  if (!price) {
    return res.status(400).json({
      error: "Live price unavailable"
    });
  }

  const proceeds = price * position.quantity;

  const pnl =
    (price - position.entryPrice) *
    position.quantity;

  paperBalance += proceeds;

  paperPositions = paperPositions.filter(
    item => item.id !== id
  );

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

// ------------------------------
// LIVE STREAM
// ------------------------------

app.get("/api/live-stream", (req, res) => {
  res.setHeader(
    "Content-Type",
    "text/event-stream"
  );

  res.setHeader(
    "Cache-Control",
    "no-cache"
  );

  res.setHeader(
    "Connection",
    "keep-alive"
  );

  res.flushHeaders?.();

  const send = () => {
    res.write(
      "data: " +
      JSON.stringify({
        ticks,
        signals,
        connected,
        lastUpdate,
        mode: "PAPER_TRADING"
      }) +
      "\n\n"
    );
  };

  send();

  const timer = setInterval(send, 1000);

  req.on("close", () => {
    clearInterval(timer);
  });
});

// ------------------------------
// MANUAL RECONNECT
// ------------------------------

app.post("/api/reconnect", async (req, res) => {
  try {
    await loginAngelOne();
    await connectSocket();

    res.json({
      success: true,
      message: "WebSocket reconnect requested"
    });

  } catch (error) {
    lastError = error.message;

    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});

// ------------------------------
// BLOCK REAL ORDERS
// ------------------------------

app.post("/api/order", (req, res) => {
  res.status(403).json({
    success: false,
    mode: "PAPER_TRADING",
    realOrdersEnabled: false,
    message: "Real orders are permanently disabled"
  });
});

// ------------------------------
// FRONTEND
// ------------------------------

app.get("*", (req, res) => {
  res.sendFile(
    path.join(__dirname, "public", "index.html")
  );
});

// ------------------------------
// START SERVER
// ------------------------------

async function start() {
  app.listen(PORT, () => {
    console.log(
      `AARADHYA TRADING BOT ${VERSION} running on ${PORT}`
    );

    console.log(
      "PAPER TRADING ONLY - REAL ORDERS DISABLED"
    );
  });

  try {
    await loginAngelOne();

    await loadAllHistorical();

    await connectSocket();

    console.log(
      "[STARTUP COMPLETE] Angel One initialized"
    );

  } catch (error) {
    lastError = error.message;

    console.error(
      "[STARTUP ERROR]",
      lastError
    );
  }
}

// Refresh historical candles periodically.
setInterval(() => {
  if (smartApi) {
    loadAllHistorical().catch(error => {
      console.error(
        "[HISTORY REFRESH ERROR]",
        error.message
      );
    });
  }
}, 5 * 60 * 1000);

start();
