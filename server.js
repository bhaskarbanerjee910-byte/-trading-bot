
require("dotenv").config();

const express = require("express");
const path = require("path");
const fs = require("fs");
const { SmartAPI, WebSocketV2 } = require("smartapi-javascript");
const { authenticator } = require("otplib");

const app = express();

app.use(express.json({ limit: "1mb" }));
app.use(express.static(path.join(__dirname, "public")));

const PORT = Number(process.env.PORT) || 3000;
const VERSION = "V18";

const DATA_DIR =
  process.env.DATA_DIR || path.join(__dirname, "data");

const PAPER_FILE = path.join(DATA_DIR, "paper-state.json");

const STARTING_BALANCE =
  Number(process.env.PAPER_STARTING_BALANCE) || 50000;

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

const INTERVALS = {
  ONE_MINUTE: { seconds: 60, label: "1 Minute" },
  FIVE_MINUTE: { seconds: 300, label: "5 Minutes" },
  FIFTEEN_MINUTE: { seconds: 900, label: "15 Minutes" }
};

let smartApi = null;
let socket = null;

let jwtToken = null;
let feedToken = null;

let connected = false;
let lastError = null;
let lastUpdate = null;
let loginInProgress = false;

const ticks = {};
const candles = {};
const signals = {};
const candleCache = {};

for (const symbol of Object.keys(MARKETS)) {
  ticks[symbol] = null;
  candles[symbol] = [];

  signals[symbol] = {
    signal: "WAIT",
    strength: 0,
    reason: "Waiting for market data"
  };

  candleCache[symbol] = {};
}

// -------------------- HELPERS --------------------

function safeNumber(value) {
  const n = Number(value);
  return Number.isFinite(n) ? n : 0;
}

function istDate(date) {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23"
  }).formatToParts(date).reduce((a, p) => {
    a[p.type] = p.value;
    return a;
  }, {});

  return `${parts.year}-${parts.month}-${parts.day} ${parts.hour}:${parts.minute}`;
}

function parseTime(value) {
  if (typeof value === "number") {
    return Math.floor(value > 1e12 ? value / 1000 : value);
  }

  const parsed = new Date(value).getTime();

  return Number.isFinite(parsed)
    ? Math.floor(parsed / 1000)
    : null;
}

function normalizeCandleRow(row) {
  let t, o, h, l, c, v;

  if (Array.isArray(row)) {
    [t, o, h, l, c, v] = row;
  } else if (row && typeof row === "object") {
    t = row.time ?? row.timestamp ?? row.date;
    o = row.open;
    h = row.high;
    l = row.low;
    c = row.close;
    v = row.volume;
  } else {
    return null;
  }

  const time = parseTime(t);

  const candle = {
    time,
    open: safeNumber(o),
    high: safeNumber(h),
    low: safeNumber(l),
    close: safeNumber(c),
    volume: safeNumber(v)
  };

  if (
    !time ||
    [candle.open, candle.high, candle.low, candle.close]
      .some(x => x <= 0)
  ) {
    return null;
  }

  return candle;
}

function mergeCandles(existing, incoming, max = 2500) {
  const map = new Map();

  for (const c of existing || []) {
    map.set(c.time, c);
  }

  for (const c of incoming || []) {
    map.set(c.time, c);
  }

  return [...map.values()]
    .sort((a, b) => a.time - b.time)
    .slice(-max);
}

// -------------------- INDICATORS --------------------

function calculateEMA(values, period) {
  if (values.length < period) return null;

  const k = 2 / (period + 1);

  let result =
    values.slice(0, period).reduce((a, b) => a + b, 0) /
    period;

  for (let i = period; i < values.length; i++) {
    result = (values[i] - result) * k + result;
  }

  return result;
}

function emaSeries(data, period) {
  const values = data.map(c => c.close);
  const out = [];

  const k = 2 / (period + 1);
  let prev = null;

  values.forEach((v, i) => {
    if (i === period - 1) {
      prev =
        values.slice(0, period).reduce((a, b) => a + b, 0) /
        period;
    } else if (i >= period) {
      prev = (v - prev) * k + prev;
    }

    if (prev !== null) {
      out.push({
        time: data[i].time,
        value: prev
      });
    }
  });

  return out;
}

function calculateRSI(values, period = 14) {
  if (values.length <= period) return null;

  let gain = 0;
  let loss = 0;

  for (let i = values.length - period; i < values.length; i++) {
    const d = values[i] - values[i - 1];

    if (d > 0) gain += d;
    else loss -= d;
  }

  if (loss === 0) return 100;

  return 100 - 100 / (1 + gain / loss);
}

function calculateSignal(list) {
  if (!list || list.length < 55) {
    return {
      signal: "WAIT",
      strength: 0,
      reason: "Waiting for at least 55 candles"
    };
  }

  const closes = list.map(c => c.close);

  const e9 = calculateEMA(closes, 9);
  const e21 = calculateEMA(closes, 21);
  const e50 = calculateEMA(closes, 50);
  const rsi = calculateRSI(closes, 14);

  if ([e9, e21, e50, rsi].some(v => v === null)) {
    return {
      signal: "WAIT",
      strength: 0,
      reason: "Indicators calculating"
    };
  }

  const price = closes.at(-1);
  const previous = closes.at(-2);

  let score = 0;
  const reasons = [];

  const add = (condition, yes, no) => {
    score += condition ? 1 : -1;
    reasons.push(condition ? yes : no);
  };

  add(
    e9 > e21,
    "EMA 9 above EMA 21",
    "EMA 9 below EMA 21"
  );

  add(
    e21 > e50,
    "EMA 21 above EMA 50",
    "EMA 21 below EMA 50"
  );

  add(
    price > e9,
    "Price above EMA 9",
    "Price below EMA 9"
  );

  add(
    price > previous,
    "Latest candle rising",
    "Latest candle falling"
  );

  if (rsi >= 50 && rsi <= 70) {
    score++;
    reasons.push("RSI bullish zone");
  } else if (rsi < 45) {
    score--;
    reasons.push("RSI weak zone");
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
    ema9: +e9.toFixed(2),
    ema21: +e21.toFixed(2),
    ema50: +e50.toFixed(2),
    rsi: +rsi.toFixed(2),
    reasons
  };
}

function refreshSignal(symbol) {
  signals[symbol] = calculateSignal(candles[symbol]);
}

// -------------------- CANDLE MANAGEMENT --------------------

function aggregateCandles(list, seconds) {
  const map = new Map();

  for (const c of list || []) {
    const bucket = Math.floor(c.time / seconds) * seconds;
    const old = map.get(bucket);

    if (!old) {
      map.set(bucket, {
        time: bucket,
        open: c.open,
        high: c.high,
        low: c.low,
        close: c.close,
        volume: safeNumber(c.volume)
      });
    } else {
      old.high = Math.max(old.high, c.high);
      old.low = Math.min(old.low, c.low);
      old.close = c.close;
      old.volume += safeNumber(c.volume);
    }
  }

  return [...map.values()]
    .sort((a, b) => a.time - b.time)
    .slice(-2500);
}

function rebuildIntervals(symbol) {
  candleCache[symbol].ONE_MINUTE = candles[symbol];

  candleCache[symbol].FIVE_MINUTE =
    aggregateCandles(candles[symbol], 300);

  candleCache[symbol].FIFTEEN_MINUTE =
    aggregateCandles(candles[symbol], 900);
}

function addOneMinuteCandle(
  symbol,
  price,
  timestamp = Date.now()
) {
  if (
    !MARKETS[symbol] ||
    !Number.isFinite(price) ||
    price <= 0
  ) return;

  const time = Math.floor(timestamp / 60000) * 60;
  const list = candles[symbol];

  let current = list[list.length - 1];

  if (!current || current.time !== time) {
    current = {
      time,
      open: price,
      high: price,
      low: price,
      close: price,
      volume: 0
    };

    list.push(current);
  } else {
    current.high = Math.max(current.high, price);
    current.low = Math.min(current.low, price);
    current.close = price;
  }

  if (list.length > 2500) list.shift();

  rebuildIntervals(symbol);
  refreshSignal(symbol);
}

function mergeHistorical(symbol, rows) {
  const parsed = (rows || [])
    .map(normalizeCandleRow)
    .filter(Boolean);

  candles[symbol] = mergeCandles(
    candles[symbol],
    parsed
  );

  rebuildIntervals(symbol);
  refreshSignal(symbol);
}

// -------------------- ANGEL ONE HISTORY --------------------

async function loadHistorical(symbol) {
  if (!smartApi || !jwtToken) return;

  const market = MARKETS[symbol];

  const now = new Date();
  const from = new Date(
    Date.now() - 5 * 24 * 60 * 60 * 1000
  );

  const params = {
    exchange: market.exchange,
    symboltoken: market.token,
    interval: "ONE_MINUTE",
    fromdate: istDate(from),
    todate: istDate(now)
  };

  try {
    const result = await smartApi.getCandleData(params);

    if (
      result &&
      result.status &&
      Array.isArray(result.data)
    ) {
      mergeHistorical(symbol, result.data);

      console.log(
        "[HISTORY]",
        symbol,
        result.data.length,
        "one-minute candles"
      );
    } else {
      console.warn(
        "[HISTORY RESPONSE]",
        symbol,
        result?.errorcode || "",
        result?.message || "No data"
      );
    }
  } catch (error) {
    console.error(
      "[HISTORY ERROR]",
      symbol,
      error.message || error
    );

    lastError = `History ${symbol}: ${error.message || error}`;
  }
}

async function loadAllHistorical() {
  if (!jwtToken) return;

  for (const symbol of Object.keys(MARKETS)) {
    await loadHistorical(symbol);

    await new Promise(resolve =>
      setTimeout(resolve, 450)
    );
  }
}

// -------------------- WEBSOCKET TICKS --------------------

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
    data.token ??
    data.symbolToken ??
    data.symboltoken ??
    ""
  );

  let raw =
    data.last_traded_price ??
    data.lastTradedPrice ??
    data.ltp ??
    data.close;

  let price = safeNumber(raw);

  if (price > 100000) {
    price /= 100;
  }

  const timestamp =
    parseTime(
      data.exchange_timestamp ??
      data.exchangeTimestamp ??
      data.last_traded_timestamp
    ) || Math.floor(Date.now() / 1000);

  if (!token || price <= 0) return null;

  return {
    token,
    price,
    timestamp: timestamp * 1000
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

    addOneMinuteCandle(
      symbol,
      parsed.price,
      parsed.timestamp
    );
  }
}

// -------------------- PAPER STORAGE --------------------

function loadPaperState() {
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true });

    if (fs.existsSync(PAPER_FILE)) {
      const saved = JSON.parse(
        fs.readFileSync(PAPER_FILE, "utf8")
      );

      return {
        balance: Number.isFinite(Number(saved.balance))
          ? Number(saved.balance)
          : STARTING_BALANCE,

        positions: Array.isArray(saved.positions)
          ? saved.positions
          : [],

        history: Array.isArray(saved.history)
          ? saved.history
          : []
      };
    }
  } catch (error) {
    console.error(
      "[PAPER STORAGE READ ERROR]",
      error.message
    );
  }

  return {
    balance: STARTING_BALANCE,
    positions: [],
    history: []
  };
}

let paperState = loadPaperState();

let paperBalance = paperState.balance;
let paperPositions = paperState.positions;
let paperHistory = paperState.history;

function savePaperState() {
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true });

    const temp = PAPER_FILE + ".tmp";

    fs.writeFileSync(
      temp,
      JSON.stringify({
        balance: paperBalance,
        positions: paperPositions,
        history: paperHistory,
        updatedAt: new Date().toISOString()
      }, null, 2)
    );

    fs.renameSync(temp, PAPER_FILE);
  } catch (error) {
    console.error(
      "[PAPER STORAGE WRITE ERROR]",
      error.message
    );

    lastError = `Paper storage: ${error.message}`;
  }
}

function currentPrice(symbol) {
  return safeNumber(ticks[symbol]?.price);
}

// -------------------- ANGEL ONE LOGIN --------------------

async function loginAngelOne() {
  if (loginInProgress) {
    throw new Error(
      "Angel One login already in progress"
    );
  }

  loginInProgress = true;

  try {
    const apiKey = (
      process.env.ANGEL_API_KEY || ""
    ).trim();

    const clientCode = (
      process.env.ANGEL_CLIENT_ID ||
      process.env.ANGEL_CLIENT_CODE ||
      ""
    ).trim();

    const password = (
      process.env.ANGEL_PASSWORD ||
      process.env.ANGEL_PIN ||
      ""
    ).trim();

    const secret = (
      process.env.ANGEL_TOTP_SECRET || ""
    )
      .replace(/\s+/g, "")
      .toUpperCase();

    if (!apiKey || !clientCode || !password || !secret) {
      throw new Error(
        "Angel One environment variables missing"
      );
    }

    if (!/^[A-Z2-7]+=*$/i.test(secret)) {
      throw new Error(
        "TOTP Secret format invalid. Enter the Base32 Secret Key, not the QR setup URL."
      );
    }

    authenticator.options = {
      ...authenticator.options,
      algorithm: "sha1",
      digits: 6,
      step: 30
    };

    smartApi = new SmartAPI({
      api_key: apiKey
    });

    const otp = authenticator.generate(secret);

    if (!/^\d{6}$/.test(otp)) {
      throw new Error(
        "TOTP generation failed"
      );
    }

    console.log("[TOTP CHECK] Secret format valid");
    console.log("[TOTP CHECK] Six-digit OTP generated");
    console.log(
      "[TOTP CHECK] Server UTC time:",
      new Date().toISOString()
    );

    const login = await smartApi.generateSession(
      clientCode,
      password,
      otp
    );

    if (!login?.status || !login?.data?.jwtToken) {
      const errorCode =
        login?.errorcode || "UNKNOWN";

      const message =
        login?.message || "Angel One login failed";

      console.error("[ANGEL LOGIN REJECTED]", {
        errorCode,
        message
      });

      throw new Error(
        `${errorCode}: ${message}`
      );
    }

    jwtToken = login.data.jwtToken;

    feedToken =
      login.data.feedToken ||
      (
        typeof smartApi.getfeedToken === "function"
          ? smartApi.getfeedToken()
          : null
      );

    if (!feedToken) {
      jwtToken = null;

      throw new Error(
        "Angel One feed token unavailable"
      );
    }

    console.log("[ANGEL LOGIN SUCCESS]");

    return true;

  } finally {
    loginInProgress = false;
  }
}

// -------------------- WEBSOCKET CONNECTION --------------------

async function connectSocket() {
  if (!jwtToken || !feedToken) {
    throw new Error("Angel One login required");
  }

  if (socket) {
    try {
      socket.close();
    } catch (_) {}
  }

  const clientCode = (
    process.env.ANGEL_CLIENT_ID ||
    process.env.ANGEL_CLIENT_CODE ||
    ""
  ).trim();

  socket = new WebSocketV2({
    jwttoken: jwtToken,
    apikey: process.env.ANGEL_API_KEY,
    clientcode: clientCode,
    feedtype: feedToken
  });

  socket.on("tick", handleTick);
  socket.on("data", handleTick);

  socket.on("error", error => {
    connected = false;

    lastError =
      error?.message || String(error);

    console.error(
      "[WEBSOCKET ERROR]",
      lastError
    );
  });

  await socket.connect();

  connected = true;
  lastError = null;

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
  }

  console.log(
    "[WEBSOCKET CONNECTED; SUBSCRIPTIONS SENT]"
  );
}

// -------------------- API ROUTES --------------------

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
    status: "Online",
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
      ltp: currentPrice(symbol),
      netChange: null,
      percentChange: null,
      tick: ticks[symbol],
      signal: signals[symbol],
      candles: candles[symbol]
    };
  }

  res.json({
    success: true,
    markets: result
  });
});

app.get("/api/candles", (req, res) => {
  const symbol = String(
    req.query.market || "NIFTY"
  ).toUpperCase();

  const interval = String(
    req.query.interval || "ONE_MINUTE"
  ).toUpperCase();

  if (!MARKETS[symbol]) {
    return res.status(400).json({
      success: false,
      error: "Unknown market"
    });
  }

  if (!INTERVALS[interval]) {
    return res.status(400).json({
      success: false,
      error: "Unsupported interval"
    });
  }

  const data =
    candleCache[symbol][interval] || [];

  res.json({
    success: true,
    symbol,
    interval,
    candles: data,
    signal: calculateSignal(data),
    count: data.length
  });
});

app.get("/api/candles/:symbol", (req, res) => {
  const symbol =
    req.params.symbol.toUpperCase();

  const interval = String(
    req.query.interval || "ONE_MINUTE"
  ).toUpperCase();

  if (!MARKETS[symbol]) {
    return res.status(404).json({
      success: false,
      error: "Unknown market"
    });
  }

  if (!INTERVALS[interval]) {
    return res.status(400).json({
      success: false,
      error: "Unsupported interval"
    });
  }

  const data =
    candleCache[symbol][interval] || [];

  res.json({
    success: true,
    symbol,
    interval,
    candles: data,
    signal: calculateSignal(data)
  });
});

app.get("/api/signals", (req, res) => {
  res.json(signals);
});

// -------------------- PAPER TRADING --------------------

app.get("/api/paper", (req, res) => {
  res.json({
    mode: "PAPER_TRADING",
    realOrdersEnabled: false,
    balance: paperBalance,
    positions: paperPositions,
    history: paperHistory
  });
});

app.post("/api/paper/buy", (req, res) => {
  const symbol = String(
    req.body.symbol || ""
  ).toUpperCase();

  const quantity = Math.floor(
    safeNumber(req.body.quantity)
  );

  const price = currentPrice(symbol);

  if (!MARKETS[symbol]) {
    return res.status(400).json({
      success: false,
      error: "Invalid symbol"
    });
  }

  if (!price || quantity < 1) {
    return res.status(400).json({
      success: false,
      error: "Live price or valid quantity unavailable"
    });
  }

  const cost = price * quantity;

  if (cost > paperBalance) {
    return res.status(400).json({
      success: false,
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

  savePaperState();

  res.json({
    success: true,
    mode: "PAPER_TRADING",
    balance: paperBalance,
    position
  });
});

app.post("/api/paper/sell", (req, res) => {
  const id = safeNumber(req.body.id);

  const position = paperPositions.find(
    item => Number(item.id) === id
  );

  if (!position) {
    return res.status(404).json({
      success: false,
      error: "Paper position not found"
    });
  }

  const price = currentPrice(position.symbol);

  if (!price) {
    return res.status(400).json({
      success: false,
      error: "Live price unavailable"
    });
  }

  const proceeds =
    price * position.quantity;

  const pnl =
    (price - position.entryPrice) *
    position.quantity;

  paperBalance += proceeds;

  paperPositions = paperPositions.filter(
    item => Number(item.id) !== id
  );

  paperHistory.unshift({
    ...position,
    action: "PAPER SELL",
    exitPrice: price,
    pnl,
    exitTime: new Date().toISOString()
  });

  savePaperState();

  res.json({
    success: true,
    mode: "PAPER_TRADING",
    balance: paperBalance,
    pnl
  });
});

// -------------------- PAPER RESTORE --------------------

app.post("/api/paper/restore", (req, res) => {
  if (
    req.body.confirmRestore !== "RESTORE_BACKUP"
  ) {
    return res.status(400).json({
      success: false,
      error:
        "Set confirmRestore to RESTORE_BACKUP to confirm."
    });
  }

  if (
    paperPositions.length ||
    paperHistory.length ||
    paperBalance !== STARTING_BALANCE
  ) {
    return res.status(409).json({
      success: false,
      error:
        "Current paper data is not empty. Export it first; restore was not applied."
    });
  }

  const backup = req.body.backup || {};

  if (
    !Number.isFinite(Number(backup.balance)) ||
    !Array.isArray(backup.positions) ||
    !Array.isArray(backup.history)
  ) {
    return res.status(400).json({
      success: false,
      error:
        "Backup must include balance, positions, and history."
    });
  }

  paperBalance = Number(backup.balance);
  paperPositions = backup.positions;
  paperHistory = backup.history;

  savePaperState();

  res.json({
    success: true,
    message: "Paper backup restored",
    balance: paperBalance
  });
});

// -------------------- LIVE STREAM --------------------

app.get("/api/live-stream", (req, res) => {
  res.setHeader(
    "Content-Type",
    "text/event-stream"
  );

  res.setHeader(
    "Cache-Control",
    "no-cache, no-transform"
  );

  res.setHeader(
    "Connection",
    "keep-alive"
  );

  res.flushHeaders?.();

  const send = () => {
    res.write(
      `data: ${JSON.stringify({
        ticks,
        signals,
        connected,
        lastUpdate,
        mode: "PAPER_TRADING"
      })}\n\n`
    );
  };

  send();

  const timer = setInterval(send, 1000);

  req.on("close", () => {
    clearInterval(timer);
  });
});

// -------------------- RECONNECT --------------------

app.post("/api/reconnect", async (req, res) => {
  try {
    await loginAngelOne();

    await loadAllHistorical();

    await connectSocket();

    res.json({
      success: true,
      message: "Angel One reconnect requested"
    });

  } catch (error) {
    connected = false;
    lastError = error.message;

    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});

// -------------------- REAL ORDERS DISABLED --------------------

app.post("/api/order", (req, res) => {
  res.status(403).json({
    success: false,
    mode: "PAPER_TRADING",
    realOrdersEnabled: false,
    message: "Real orders are permanently disabled"
  });
});

// -------------------- FRONTEND --------------------

app.get("*", (req, res) => {
  res.sendFile(
    path.join(__dirname, "public", "index.html")
  );
});

// -------------------- START SERVER --------------------

async function start() {
  app.listen(PORT, () => {
    console.log(
      `AARADHYA TRADING BOT ${VERSION} running on ${PORT}`
    );

    console.log(
      "PAPER TRADING ONLY - REAL ORDERS DISABLED"
    );
  });

  savePaperState();

  try {
    await loginAngelOne();

    await loadAllHistorical();

    await connectSocket();

    console.log("[STARTUP COMPLETE]");

  } catch (error) {
    connected = false;
    lastError = error.message;

    console.error(
      "[STARTUP ERROR]",
      lastError
    );
  }
}

// -------------------- HISTORY REFRESH --------------------

setInterval(() => {
  if (smartApi && jwtToken) {
    loadAllHistorical().catch(error => {
      console.error(
        "[HISTORY REFRESH]",
        error.message
      );
    });
  }
}, 5 * 60 * 1000);

start();
