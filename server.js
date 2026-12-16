
"use strict";

require("dotenv").config();

const express = require("express");
const path = require("path");
const https = require("https");
const crypto = require("crypto");
const { SmartAPI, WebSocketV2 } = require("smartapi-javascript");
const { authenticator } = require("otplib");

const app = express();
const PORT = Number(process.env.PORT) || 3000;

app.disable("x-powered-by");
app.use(express.json({ limit: "100kb" }));
app.use(express.static(path.join(__dirname, "public")));

// =====================================================
// SECURITY: PAPER TRADING ONLY
// =====================================================

const REAL_ORDERS_ENABLED = false;

app.use((req, res, next) => {
  if (/^\/api\/order(?:\/|$)/i.test(req.path)) {
    return res.status(403).json({
      success: false,
      error: "REAL ORDER PLACEMENT DISABLED",
      mode: "PAPER_ONLY"
    });
  }
  next();
});

const CONFIG = {
  apiKey: process.env.ANGEL_API_KEY,
  clientCode:
    process.env.ANGEL_CLIENT_CODE ||
    process.env.ANGEL_CLIENT_ID,
  password:
    process.env.ANGEL_PASSWORD ||
    process.env.ANGEL_PIN,
  totpSecret: process.env.ANGEL_TOTP_SECRET
};

const INDEXES = {
  NIFTY: {
    token: "99926000",
    name: "NIFTY",
    exchange: "NSE",
    exchangeType: 1,
    tradingSymbol: "Nifty 50"
  },
  BANKNIFTY: {
    token: "99926009",
    name: "BANKNIFTY",
    exchange: "NSE",
    exchangeType: 1,
    tradingSymbol: "Nifty Bank"
  },
  SENSEX: {
    token: "99919000",
    name: "SENSEX",
    exchange: "BSE",
    exchangeType: 3,
    tradingSymbol: "SENSEX"
  }
};

const MASTER_URL =
  "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json";

let smartApi = null;
let sessionData = null;
let marketSocket = null;

let socketConnected = false;
let socketConnecting = false;
let reconnectTimer = null;
let reconnectDelay = 5000;
let socketGeneration = 0;
let lastTickAt = null;
let lastSocketError = null;

let instrumentMaster = [];
let masterLoaded = false;

const marketData = {};

for (const [symbol, info] of Object.entries(INDEXES)) {
  marketData[symbol] = {
    symbol,
    name: symbol,
    token: info.token,
    price: 0,
    previousPrice: 0,
    change: 0,
    changePercent: 0,
    officialClose: null,
    lastAvailablePrice: 0,
    source: "WAITING",
    updatedAt: null,
    closeDate: null
  };
}

const optionContracts = {
  NIFTY: null,
  BANKNIFTY: null,
  SENSEX: null
};

const optionData = {
  NIFTY: { CE: null, PE: null },
  BANKNIFTY: { CE: null, PE: null },
  SENSEX: { CE: null, PE: null }
};

const tickHistory = {
  NIFTY: [],
  BANKNIFTY: [],
  SENSEX: []
};

const candleCache = {
  NIFTY: [],
  BANKNIFTY: [],
  SENSEX: []
};

const paperTrading = {
  balance: 100000,
  initialBalance: 100000,
  positions: [],
  history: [],
  nextId: 1
};

const sseClients = new Set();

// =====================================================
// UTILITIES
// =====================================================

function log(...args) {
  console.log(new Date().toISOString(), ...args);
}

function safeNumber(value, fallback = 0) {
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

function round(value, decimals = 2) {
  const p = 10 ** decimals;
  return Math.round(value * p) / p;
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function isoNow() {
  return new Date().toISOString();
}

function istParts(date = new Date()) {
  const parts = new Intl.DateTimeFormat("en-GB", {
    timeZone: "Asia/Kolkata",
    weekday: "short",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23"
  }).formatToParts(date);

  const get = key =>
    parts.find(x => x.type === key)?.value || "";

  return {
    weekday: get("weekday"),
    year: get("year"),
    month: get("month"),
    day: get("day"),
    hour: Number(get("hour")),
    minute: Number(get("minute"))
  };
}

function marketOpen() {
  const p = istParts();
  const day = new Date().toLocaleString("en-US", {
    timeZone: "Asia/Kolkata",
    weekday: "short"
  });

  const weekday = ["Mon", "Tue", "Wed", "Thu", "Fri"].includes(day);
  const minutes = p.hour * 60 + p.minute;

  return weekday && minutes >= 555 && minutes <= 930;
}

function todayIST() {
  const p = istParts();
  return `${p.year}-${p.month}-${p.day}`;
}

function dateForAngel(date) {
  const p = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23"
  }).formatToParts(date);

  const get = k => p.find(x => x.type === k)?.value || "00";

  return `${get("year")}-${get("month")}-${get("day")} ${get("hour")}:${get("minute")}`;
}

function sendSSE(event, data) {
  const message = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;

  for (const client of [...sseClients]) {
    try {
      client.write(message);
    } catch (_) {
      sseClients.delete(client);
    }
  }
}

function getMarketSnapshot() {
  return {
    ...marketData,
    connected: socketConnected,
    marketOpen: marketOpen(),
    lastTickAt
  };
}

function makeCorrelation() {
  return crypto.randomBytes(5).toString("hex").slice(0, 10);
}

// =====================================================
// ANGEL ONE LOGIN
// =====================================================

async function loginAngelOne() {
  if (
    !CONFIG.apiKey ||
    !CONFIG.clientCode ||
    !CONFIG.password ||
    !CONFIG.totpSecret
  ) {
    throw new Error("Angel One Environment Variables missing");
  }

  smartApi = new SmartAPI({
    api_key: CONFIG.apiKey
  });

  const otp = authenticator.generate(CONFIG.totpSecret);

  log("[ANGEL] Login started");

  const response = await smartApi.generateSession(
    CONFIG.clientCode,
    CONFIG.password,
    otp
  );

  if (
    !response ||
    response.status !== true ||
    !response.data
  ) {
    throw new Error(response?.message || "Angel login failed");
  }

  const jwtToken = response.data.jwtToken;
  const feedToken = response.data.feedToken;

  if (!jwtToken || !feedToken) {
    throw new Error("JWT or Feed Token missing");
  }

  sessionData = {
    jwtToken,
    feedToken,
    refreshToken: response.data.refreshToken
  };

  log("[ANGEL] Login successful");

  return sessionData;
}

// =====================================================
// INSTRUMENT MASTER
// =====================================================

function downloadJSON(url) {
  return new Promise((resolve, reject) => {
    const request = https.get(
      url,
      { timeout: 25000 },
      response => {
        if (response.statusCode !== 200) {
          response.resume();
          return reject(
            new Error("Master HTTP " + response.statusCode)
          );
        }

        let body = "";

        response.on("data", chunk => {
          body += chunk;
        });

        response.on("end", () => {
          try {
            resolve(JSON.parse(body));
          } catch (error) {
            reject(error);
          }
        });
      }
    );

    request.on("timeout", () => {
      request.destroy(new Error("Master download timeout"));
    });

    request.on("error", reject);
  });
}

async function loadInstrumentMaster() {
  try {
    log("[MASTER] Downloading...");

    const data = await downloadJSON(MASTER_URL);

    if (!Array.isArray(data)) {
      throw new Error("Invalid instrument master");
    }

    instrumentMaster = data;
    masterLoaded = true;

    log("[MASTER] Loaded", data.length, "instruments");

    return true;
  } catch (error) {
    masterLoaded = false;
    log("[MASTER ERROR]", error.message);
    return false;
  }
}

// =====================================================
// EXPIRY PARSING
// =====================================================

function parseExpiry(value) {
  if (!value) return null;

  const text = String(value).trim().toUpperCase();

  const match = text.match(/^(\d{1,2})([A-Z]{3})(\d{4})$/);

  if (match) {
    const months = {
      JAN: 0, FEB: 1, MAR: 2, APR: 3,
      MAY: 4, JUN: 5, JUL: 6, AUG: 7,
      SEP: 8, OCT: 9, NOV: 10, DEC: 11
    };

    const month = months[match[2]];

    if (month === undefined) return null;

    return new Date(
      Number(match[3]),
      month,
      Number(match[1]),
      23, 59, 59
    );
  }

  const date = new Date(value);

  return Number.isNaN(date.getTime()) ? null : date;
}

function getOptionExchange(symbol) {
  return symbol === "SENSEX" ? "BFO" : "NFO";
}

function getOptionExchangeType(symbol) {
  return symbol === "SENSEX" ? 4 : 2;
}

function selectOptionContracts(symbol) {
  const spot = marketData[symbol].price;

  if (!spot || !masterLoaded) return null;

  const exchange = getOptionExchange(symbol);

  const rows = instrumentMaster.filter(row =>
    row.exch_seg === exchange &&
    row.name === symbol &&
    row.instrumenttype === "OPTIDX"
  );

  if (!rows.length) return null;

  const today = new Date();
  today.setHours(0, 0, 0, 0);

  const expiries = [...new Set(
    rows.map(row => row.expiry).filter(Boolean)
  )]
    .map(value => ({
      value,
      date: parseExpiry(value)
    }))
    .filter(x => x.date && x.date >= today)
    .sort((a, b) => a.date - b.date);

  if (!expiries.length) return null;

  const expiry = expiries[0].value;

  const expiryRows = rows.filter(row => row.expiry === expiry);

  const strikes = [...new Set(
    expiryRows
      .map(row => safeNumber(row.strike) / 100)
      .filter(x => x > 0)
  )].sort((a, b) => a - b);

  if (!strikes.length) return null;

  const strike = strikes.reduce((best, current) =>
    Math.abs(current - spot) < Math.abs(best - spot)
      ? current : best
  );

  const ce = expiryRows.find(row =>
    String(row.symbol || "").endsWith("CE") &&
    safeNumber(row.strike) / 100 === strike
  );

  const pe = expiryRows.find(row =>
    String(row.symbol || "").endsWith("PE") &&
    safeNumber(row.strike) / 100 === strike
  );

  if (!ce || !pe) return null;

  return {
    expiry,
    strike,
    CE: {
      symbol: ce.symbol,
      token: String(ce.token),
      lotSize: safeNumber(ce.lotsize, 1),
      price: 0
    },
    PE: {
      symbol: pe.symbol,
      token: String(pe.token),
      lotSize: safeNumber(pe.lotsize, 1),
      price: 0
    }
  };
}

// =====================================================
// WEBSOCKET SUBSCRIPTION
// =====================================================

function subscribeGroup(exchangeType, tokens, label) {
  if (!marketSocket || !socketConnected || !tokens.length) return;

  const unique = [...new Set(tokens.map(String))];

  const request = {
    correlationID: makeCorrelation(),
    action: 1,
    mode: 1,
    exchangeType,
    tokens: unique
  };

  try {
    marketSocket.fetchData(request);
    log("[WS] Subscription requested:", label, unique.length);
  } catch (error) {
    log("[WS SUBSCRIBE ERROR]", label, error.message);
  }
}

function subscribeIndexTokens() {
  subscribeGroup(
    1,
    [INDEXES.NIFTY.token, INDEXES.BANKNIFTY.token],
    "NSE INDEX"
  );

  subscribeGroup(
    3,
    [INDEXES.SENSEX.token],
    "BSE INDEX"
  );
}

function subscribeOptionTokens() {
  const groups = { 2: [], 4: [] };

  for (const symbol of Object.keys(optionContracts)) {
    const contract = optionContracts[symbol];
    if (!contract) continue;

    const type = getOptionExchangeType(symbol);

    groups[type].push(contract.CE.token, contract.PE.token);
  }

  subscribeGroup(2, groups[2], "NFO OPTIONS");
  subscribeGroup(4, groups[4], "BFO OPTIONS");
}

function refreshOptionContracts() {
  if (!masterLoaded) return false;

  let changed = false;

  for (const symbol of Object.keys(INDEXES)) {
    const selected = selectOptionContracts(symbol);
    if (!selected) continue;

    const old = optionContracts[symbol];

    const oldSignature = old
      ? `${old.CE.token}:${old.PE.token}`
      : "";

    const newSignature =
      `${selected.CE.token}:${selected.PE.token}`;

    if (oldSignature !== newSignature) {
      optionContracts[symbol] = selected;

      optionData[symbol] = {
        CE: { ...selected.CE, price: 0 },
        PE: { ...selected.PE, price: 0 }
      };

      changed = true;

      log(
        "[OPTIONS] Selected",
        symbol,
        selected.expiry,
        selected.strike
      );
    }
  }

  if (changed && socketConnected) {
    subscribeOptionTokens();
  }

  return changed;
}

// =====================================================
// TICK PARSING
// =====================================================

function normalizeTick(tick) {
  if (!tick || typeof tick !== "object") return null;

  const token = String(
    tick.token ??
    tick.symbolToken ??
    tick.symboltoken ??
    ""
  );

  let raw = safeNumber(
    tick.last_traded_price ??
    tick.lastTradedPrice ??
    tick.ltp ??
    tick.lastTradedPrice
  );

  if (!token || raw <= 0) return null;

  // SmartAPI binary LTP values are in paise.
  const price = raw / 100;

  if (!Number.isFinite(price) || price <= 0) return null;

  return {
    token,
    price,
    raw: tick
  };
}

function addTickHistory(symbol, price) {
  const history = tickHistory[symbol];

  history.push({
    price,
    time: Date.now()
  });

  if (history.length > 1500) {
    history.shift();
  }
}

function handleMarketTick(tick) {
  const normalized = normalizeTick(tick);

  if (!normalized) return;

  const { token, price } = normalized;

  lastTickAt = isoNow();

  for (const symbol of Object.keys(INDEXES)) {
    if (token !== INDEXES[symbol].token) continue;

    const item = marketData[symbol];

    item.price = price;
    item.lastAvailablePrice = price;
    item.source = "ANGEL_ONE_WEBSOCKET";
    item.updatedAt = isoNow();

    if (!item.previousPrice && item.officialClose) {
      item.previousPrice = item.officialClose;
    }

    if (item.previousPrice) {
      item.change = round(price - item.previousPrice);
      item.changePercent = round(
        (item.change / item.previousPrice) * 100
      );
    }

    addTickHistory(symbol, price);

    sendSSE("market", getMarketSnapshot());

    if (!optionContracts[symbol]) {
      refreshOptionContracts();
    }
  }

  for (const symbol of Object.keys(optionContracts)) {
    const contract = optionContracts[symbol];

    if (!contract) continue;

    for (const side of ["CE", "PE"]) {
      const selected = contract[side];

      if (token !== selected.token) continue;

      optionData[symbol][side] = {
        ...selected,
        price
      };

      updatePaperPositions();

      sendSSE("options", optionData);
      sendSSE("paper", getPaperSummary());
    }
  }
}

// =====================================================
// WEBSOCKET CONNECTION / RECONNECT
// =====================================================

function clearReconnectTimer() {
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }
}

function scheduleReconnect() {
  if (reconnectTimer) return;

  const delay = reconnectDelay;

  reconnectTimer = setTimeout(async () => {
    reconnectTimer = null;

    try {
      if (!sessionData) {
        await loginAngelOne();
      }

      await connectMarketSocket();
    } catch (error) {
      lastSocketError = error.message;
      log("[RECONNECT ERROR]", error.message);

      reconnectDelay = Math.min(reconnectDelay * 2, 60000);
      scheduleReconnect();
    }
  }, delay);
}

async function connectMarketSocket() {
  if (socketConnecting || socketConnected) return;

  if (!sessionData) await loginAngelOne();

  socketConnecting = true;

  const generation = ++socketGeneration;

  try {
    const ws = new WebSocketV2({
      jwttoken: sessionData.jwtToken,
      apikey: CONFIG.apiKey,
      clientcode: CONFIG.clientCode,
      feedtype: sessionData.feedToken
    });

    marketSocket = ws;

    ws.on("tick", tick => {
      if (generation !== socketGeneration) return;

      handleMarketTick(tick);
    });

    ws.on("error", error => {
      if (generation !== socketGeneration) return;

      lastSocketError = error?.message || String(error);
      log("[WS ERROR]", lastSocketError);
    });

    ws.on("close", () => {
      if (generation !== socketGeneration) return;

      log("[WS] Closed");

      socketConnected = false;
      socketConnecting = false;
      marketSocket = null;

      sendSSE("connection", { connected: false });

      scheduleReconnect();
    });

    await ws.connect();

    if (generation !== socketGeneration) {
      try { ws.close(); } catch (_) {}
      return;
    }

    socketConnecting = false;
    socketConnected = true;
    reconnectDelay = 5000;
    lastSocketError = null;

    log("[WS] Connected");

    subscribeIndexTokens();

    await sleep(1500);

    refreshOptionContracts();
    subscribeOptionTokens();

    sendSSE("connection", { connected: true });

  } catch (error) {
    socketConnecting = false;
    socketConnected = false;

    lastSocketError = error.message;

    log("[WS CONNECT ERROR]", error.message);

    scheduleReconnect();
  }
}

async function reconnectAngelOne() {
  clearReconnectTimer();

  socketGeneration++;

  const old = marketSocket;

  marketSocket = null;
  socketConnected = false;
  socketConnecting = false;
  sessionData = null;

  if (old) {
    try { old.close(); } catch (_) {}
  }

  await loginAngelOne();
  await connectMarketSocket();
}

// =====================================================
// HISTORICAL DATA AND DAILY CLOSE
// =====================================================

async function fetchCandles(symbol, interval, days = 5) {
  if (!smartApi || !sessionData) {
    throw new Error("Angel session unavailable");
  }

  const info = INDEXES[symbol];
  if (!info) throw new Error("Invalid symbol");

  const now = new Date();
  const from = new Date(now.getTime() - days * 86400000);

  const response = await smartApi.getCandleData({
    exchange: info.exchange,
    symboltoken: info.token,
    interval,
    fromdate: dateForAngel(from),
    todate: dateForAngel(now)
  });

  if (!response || response.status !== true) {
    throw new Error(response?.message || "Candle API failed");
  }

  return (response.data || []).map(row => ({
    time: Math.floor(new Date(row[0]).getTime() / 1000),
    date: row[0],
    open: safeNumber(row[1]),
    high: safeNumber(row[2]),
    low: safeNumber(row[3]),
    close: safeNumber(row[4]),
    volume: safeNumber(row[5])
  })).filter(c => c.time > 0 && c.close > 0);
}

async function refreshDailyData(symbol) {
  try {
    const candles = await fetchCandles(symbol, "ONE_DAY", 15);

    if (!candles.length) return;

    candleCache[symbol] = candles;

    const today = todayIST();

    const todays = candles.filter(c =>
      String(c.date).slice(0, 10) === today
    );

    const last = candles[candles.length - 1];
    const previous = candles.length > 1
      ? candles[candles.length - 2]
      : null;

    const item = marketData[symbol];

    if (last) {
      item.lastAvailablePrice = last.close;
    }

    if (todays.length) {
      const currentDay = todays[todays.length - 1];

      item.officialClose = marketOpen()
        ? null
        : currentDay.close;

      item.closeDate = today;

      if (!marketOpen() && !item.price) {
        item.price = currentDay.close;
        item.source = "ANGEL_ONE_DAILY_CANDLE";
      }
    } else if (last && !item.price) {
      item.price = last.close;
      item.source = "LAST_HISTORICAL_CANDLE";
    }

    if (previous) {
      item.previousPrice = previous.close;
    }

    if (item.price > 0 && item.previousPrice > 0) {
      item.change = round(item.price - item.previousPrice);
      item.changePercent = round(
        item.change / item.previousPrice * 100
      );
    }

    sendSSE("market", getMarketSnapshot());

  } catch (error) {
    log("[DAILY DATA ERROR]", symbol, error.message);
  }
}

async function refreshAllDailyData() {
  if (!sessionData) return;

  for (const symbol of Object.keys(INDEXES)) {
    await refreshDailyData(symbol);
    await sleep(500);
  }
}

// =====================================================
// TECHNICAL INDICATORS
// =====================================================

function calculateEMA(values, period) {
  if (values.length < period) return null;

  const multiplier = 2 / (period + 1);

  let ema = values.slice(0, period)
    .reduce((sum, value) => sum + value, 0) / period;

  for (let i = period; i < values.length; i++) {
    ema = (values[i] - ema) * multiplier + ema;
  }

  return round(ema, 2);
}

function calculateRSI(values, period = 14) {
  if (values.length <= period) return null;

  let gains = 0;
  let losses = 0;

  for (let i = 1; i <= period; i++) {
    const diff = values[i] - values[i - 1];

    if (diff > 0) gains += diff;
    else losses += Math.abs(diff);
  }

  let avgGain = gains / period;
  let avgLoss = losses / period;

  for (let i = period + 1; i < values.length; i++) {
    const diff = values[i] - values[i - 1];

    avgGain = (avgGain * (period - 1) + Math.max(diff, 0)) / period;
    avgLoss = (avgLoss * (period - 1) + Math.max(-diff, 0)) / period;
  }

  if (avgLoss === 0) return 100;

  return round(
    100 - 100 / (1 + avgGain / avgLoss),
    2
  );
}

function calculateMACD(values) {
  if (values.length < 35) return null;

  const fast = [];
  const slow = [];

  for (let i = 0; i < values.length; i++) {
    const part = values.slice(0, i + 1);

    fast.push(calculateEMA(part, 12));
    slow.push(calculateEMA(part, 26));
  }

  const macdValues = [];

  for (let i = 0; i < values.length; i++) {
    if (fast[i] !== null && slow[i] !== null) {
      macdValues.push(fast[i] - slow[i]);
    }
  }

  const current = macdValues[macdValues.length - 1];
  const signal = calculateEMA(macdValues, 9);

  return {
    macd: round(current, 2),
    signal,
    histogram: signal === null
      ? null
      : round(current - signal, 2)
  };
}

function calculateVWAP(candles) {
  if (!candles.length) return null;

  const today = todayIST();

  const todays = candles.filter(c =>
    String(c.date).slice(0, 10) === today
  );

  if (!todays.length) return null;

  let totalPV = 0;
  let totalVolume = 0;

  for (const candle of todays) {
    const typical =
      (candle.high + candle.low + candle.close) / 3;

    const volume = safeNumber(candle.volume);

    totalPV += typical * volume;
    totalVolume += volume;
  }

  return totalVolume > 0
    ? round(totalPV / totalVolume, 2)
    : null;
}

function getIndicators(symbol) {
  const candles = candleCache[symbol] || [];

  const values = candles.map(c => c.close);

  const livePrice = marketData[symbol].price;

  if (livePrice > 0) {
    values[values.length - 1] = livePrice;
  }

  const ema9 = calculateEMA(values, 9);
  const ema21 = calculateEMA(values, 21);
  const ema50 = calculateEMA(values, 50);

  return {
    EMA9: ema9,
    EMA21: ema21,
    EMA50: ema50,
    RSI14: calculateRSI(values, 14),
    MACD: calculateMACD(values),
    VWAP: calculateVWAP(candles),
    source: "ANGEL_ONE_HISTORICAL_CANDLES",
    candleCount: candles.length
  };
}

// =====================================================
// PAPER TRADING
// =====================================================

function getOptionPrice(symbol, side) {
  return safeNumber(optionData[symbol]?.[side]?.price);
}

function updatePaperPositions() {
  for (const position of paperTrading.positions) {
    const ltp = getOptionPrice(position.symbol, position.side);

    if (ltp > 0) {
      position.ltp = ltp;
      position.pnl = round(
        (ltp - position.entryPrice) * position.quantity
      );
    }
  }
}

function getPaperSummary() {
  updatePaperPositions();

  const unrealizedPnL = paperTrading.positions.reduce(
    (sum, p) => sum + p.pnl,
    0
  );

  return {
    balance: round(paperTrading.balance),
    initialBalance: paperTrading.initialBalance,
    unrealizedPnL: round(unrealizedPnL),
    positions: paperTrading.positions,
    history: paperTrading.history
  };
}

app.post("/api/paper/buy", (req, res) => {
  const symbol = String(req.body.symbol || "").toUpperCase();
  const side = String(req.body.side || "").toUpperCase();

  const quantity = Math.floor(
    safeNumber(req.body.quantity, 1)
  );

  if (!INDEXES[symbol] || !["CE", "PE"].includes(side)) {
    return res.status(400).json({
      success: false,
      error: "Invalid symbol or option side"
    });
  }

  if (quantity <= 0 || quantity > 10000) {
    return res.status(400).json({
      success: false,
      error: "Invalid quantity"
    });
  }

  const contract = optionContracts[symbol];
  const price = getOptionPrice(symbol, side);

  if (!contract || price <= 0) {
    return res.status(400).json({
      success: false,
      error: "Live option premium unavailable"
    });
  }

  const total = price * quantity;

  if (total > paperTrading.balance) {
    return res.status(400).json({
      success: false,
      error: "Insufficient paper balance"
    });
  }

  paperTrading.balance -= total;

  const position = {
    id: paperTrading.nextId++,
    symbol,
    side,
    optionSymbol: contract[side].symbol,
    quantity,
    entryPrice: price,
    ltp: price,
    pnl: 0,
    createdAt: isoNow()
  };

  paperTrading.positions.push(position);

  paperTrading.history.unshift({
    type: "BUY",
    ...position
  });

  sendSSE("paper", getPaperSummary());

  res.json({
    success: true,
    position,
    summary: getPaperSummary()
  });
});

app.post("/api/paper/sell", (req, res) => {
  const id = safeNumber(req.body.id);

  const index = paperTrading.positions.findIndex(
    p => p.id === id
  );

  if (index < 0) {
    return res.status(404).json({
      success: false,
      error: "Paper position not found"
    });
  }

  const position = paperTrading.positions[index];

  const price = getOptionPrice(
    position.symbol,
    position.side
  );

  if (price <= 0) {
    return res.status(400).json({
      success: false,
      error: "Live option premium unavailable"
    });
  }

  const pnl = round(
    (price - position.entryPrice) * position.quantity
  );

  paperTrading.balance += price * position.quantity;

  paperTrading.positions.splice(index, 1);

  const closed = {
    ...position,
    exitPrice: price,
    pnl,
    closedAt: isoNow()
  };

  paperTrading.history.unshift({
    type: "SELL",
    ...closed
  });

  sendSSE("paper", getPaperSummary());

  res.json({
    success: true,
    closed,
    summary: getPaperSummary()
  });
});

app.get("/api/paper", (req, res) => {
  res.json({
    success: true,
    ...getPaperSummary()
  });
});

app.get("/api/paper/history", (req, res) => {
  res.json({
    success: true,
    history: paperTrading.history
  });
});

// =====================================================
// CANDLES API
// =====================================================

app.get("/api/candles", async (req, res) => {
  try {
    const symbol = String(
      req.query.symbol || "NIFTY"
    ).toUpperCase();

    const interval = String(
      req.query.interval || "FIVE_MINUTE"
    ).toUpperCase();

    const allowed = [
      "ONE_MINUTE",
      "THREE_MINUTE",
      "FIVE_MINUTE",
      "TEN_MINUTE",
      "FIFTEEN_MINUTE",
      "THIRTY_MINUTE",
      "ONE_HOUR",
      "ONE_DAY"
    ];

    if (!INDEXES[symbol]) {
      return res.status(400).json({
        success: false,
        error: "Invalid symbol"
      });
    }

    if (!allowed.includes(interval)) {
      return res.status(400).json({
        success: false,
        error: "Invalid interval"
      });
    }

    const candles = await fetchCandles(
      symbol,
      interval,
      interval === "ONE_DAY" ? 90 : 5
    );

    res.json({
      success: true,
      symbol,
      interval,
      count: candles.length,
      candles
    });

  } catch (error) {
    log("[CANDLE ERROR]", error.message);

    res.status(502).json({
      success: false,
      error: error.message
    });
  }
});

// =====================================================
// STATUS API
// =====================================================

app.get("/api/status", (req, res) => {
  res.json({
    success: true,
    version: "V15",
    mode: "PAPER_TRADING_ONLY",
    realOrdersEnabled: false,
    angelConnected: Boolean(sessionData),
    websocketConnected: socketConnected,
    tickReceived: Boolean(lastTickAt),
    lastTickAt,
    lastSocketError,
    marketOpen: marketOpen(),
    markets: getMarketSnapshot(),
    options: optionData,
    contracts: optionContracts,
    paperTrading: getPaperSummary(),
    indicators: {
      NIFTY: getIndicators("NIFTY"),
      BANKNIFTY: getIndicators("BANKNIFTY"),
      SENSEX: getIndicators("SENSEX")
    },
    serverTime: isoNow()
  });
});

app.get("/api/markets", (req, res) => {
  res.json({
    success: true,
    markets: getMarketSnapshot()
  });
});

app.get("/api/options", (req, res) => {
  res.json({
    success: true,
    options: optionData,
    contracts: optionContracts
  });
});

app.get("/api/indicators", (req, res) => {
  res.json({
    success: true,
    indicators: {
      NIFTY: getIndicators("NIFTY"),
      BANKNIFTY: getIndicators("BANKNIFTY"),
      SENSEX: getIndicators("SENSEX")
    }
  });
});

// =====================================================
// SSE LIVE STREAM
// =====================================================

app.get("/api/live-stream", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");
  res.setHeader("X-Accel-Buffering", "no");

  res.flushHeaders?.();

  sseClients.add(res);

  res.write(
    `event: market\ndata: ${JSON.stringify(getMarketSnapshot())}\n\n`
  );

  res.write(
    `event: options\ndata: ${JSON.stringify(optionData)}\n\n`
  );

  const heartbeat = setInterval(() => {
    try {
      res.write(": heartbeat\n\n");
    } catch (_) {
      clearInterval(heartbeat);
      sseClients.delete(res);
    }
  }, 20000);

  req.on("close", () => {
    clearInterval(heartbeat);
    sseClients.delete(res);
  });
});

// =====================================================
// MANUAL RECONNECT
// =====================================================

app.post("/api/reconnect", async (req, res) => {
  try {
    await reconnectAngelOne();

    res.json({
      success: true,
      message: "Reconnect completed"
    });
  } catch (error) {
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});

// =====================================================
// HEALTH
// =====================================================

app.get("/health", (req, res) => {
  res.json({
    success: true,
    status: "running",
    version: "V15",
    websocketConnected: socketConnected,
    tickReceived: Boolean(lastTickAt),
    realOrdersEnabled: false,
    time: isoNow()
  });
});

// =====================================================
// STARTUP
// =====================================================

async function startSystem() {
  await loadInstrumentMaster();

  try {
    await loginAngelOne();
    await connectMarketSocket();

    await refreshAllDailyData();

  } catch (error) {
    log("[STARTUP ERROR]", error.message);
    scheduleReconnect();
  }

  setInterval(async () => {
    if (!masterLoaded) {
      await loadInstrumentMaster();
    }

    if (socketConnected) {
      refreshOptionContracts();
    }
  }, 60000);

  setInterval(() => {
    if (sessionData) {
      refreshAllDailyData();
    }
  }, 300000);

  setInterval(() => {
    sendSSE("market", getMarketSnapshot());
    sendSSE("options", optionData);
    sendSSE("paper", getPaperSummary());
  }, 5000);

  setInterval(() => {
    if (
      !socketConnected &&
      !socketConnecting &&
      !reconnectTimer
    ) {
      scheduleReconnect();
    }
  }, 15000);
}

const server = app.listen(PORT, () => {
  console.log("");
  console.log("======================================");
  console.log(" AARADHYA TRADING BOT V15");
  console.log(" PAPER TRADING ONLY");
  console.log(" REAL ORDERS: DISABLED");
  console.log(" PORT:", PORT);
  console.log("======================================");

  startSystem().catch(error => {
    log("[FATAL STARTUP]", error.message);
  });
});

process.on("unhandledRejection", error => {
  log("[UNHANDLED REJECTION]", error?.message || error);
});

process.on("uncaughtException", error => {
  log("[UNCAUGHT EXCEPTION]", error.message);
});

process.on("SIGTERM", () => {
  log("[SYSTEM] SIGTERM");

  clearReconnectTimer();

  try {
    if (marketSocket) marketSocket.close();
  } catch (_) {}

  server.close(() => process.exit(0));
});
