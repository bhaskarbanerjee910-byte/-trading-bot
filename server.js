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

// =====================================================
// SECURITY: PAPER TRADING ONLY. REAL ORDERS NEVER ENABLED.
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

app.use(express.static(path.join(__dirname, "public")));

// =====================================================
// CONFIGURATION
// =====================================================

const CONFIG = {
  apiKey: process.env.ANGEL_API_KEY,
  clientCode: process.env.ANGEL_CLIENT_CODE || process.env.ANGEL_CLIENT_ID,
  password: process.env.ANGEL_PASSWORD || process.env.ANGEL_PIN,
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

const LIVE_TICK_MAX_AGE = 15000;
const INDICATOR_HISTORY_DAYS = 5;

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

// =====================================================
// OPTION DATA
// =====================================================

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

// =====================================================
// HISTORICAL DATA
// =====================================================

const dailyCandleCache = {
  NIFTY: [],
  BANKNIFTY: [],
  SENSEX: []
};

const indicatorCandleCache = {
  NIFTY: [],
  BANKNIFTY: [],
  SENSEX: []
};

const tickHistory = {
  NIFTY: [],
  BANKNIFTY: [],
  SENSEX: []
};

const optionCloseCache = new Map();

const sseClients = new Set();

// =====================================================
// PAPER TRADING
// Quantity entered by user = LOTS
// =====================================================

const paperTrading = {
  balance: 100000,
  initialBalance: 100000,
  positions: [],
  history: [],
  nextId: 1
};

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
  return Math.round((value + Number.EPSILON) * p) / p;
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

function todayIST() {
  const p = istParts();
  return `${p.year}-${p.month}-${p.day}`;
}

function dateForAngel(date) {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23"
  }).formatToParts(date);

  const get = key =>
    parts.find(x => x.type === key)?.value || "00";

  return `${get("year")}-${get("month")}-${get("day")} ${get("hour")}:${get("minute")}`;
}

function marketOpen() {
  const p = istParts();

  const weekday = [
    "Mon",
    "Tue",
    "Wed",
    "Thu",
    "Fri"
  ].includes(p.weekday);

  const minutes = p.hour * 60 + p.minute;

  // Weekends and out-of-hours are blocked.
  // Exchange holidays are not independently checked here.

  return weekday &&
    minutes >= 555 &&
    minutes <= 930;
}

function isFreshTimestamp(
  timestamp,
  maxAge = LIVE_TICK_MAX_AGE
) {
  if (!timestamp) return false;

  const time = new Date(timestamp).getTime();

  if (!Number.isFinite(time)) return false;

  const age = Date.now() - time;

  return age >= 0 && age <= maxAge;
}

function hasFreshOptionPrice(symbol, side) {
  const option = optionData[symbol]?.[side];

  return Boolean(
    marketOpen() &&
    socketConnected &&
    option &&
    safeNumber(option.livePrice) > 0 &&
    isFreshTimestamp(option.updatedAt)
  );
}

function sendSSE(event, data) {
  const message =
    `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;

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
    throw new Error(
      "Angel One environment variables missing"
    );
  }

  smartApi = new SmartAPI({
    api_key: CONFIG.apiKey
  });

  const otp = authenticator.generate(
    CONFIG.totpSecret
  );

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
    throw new Error(
      response?.message || "Angel login failed"
    );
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
            new Error(
              "Master HTTP " + response.statusCode
            )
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
      request.destroy(
        new Error("Master download timeout")
      );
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

    log(
      "[MASTER] Loaded",
      data.length,
      "instruments"
    );

    return true;

  } catch (error) {
    masterLoaded = false;

    log("[MASTER ERROR]", error.message);

    return false;
  }
}

// =====================================================
// OPTION CONTRACT SELECTION
// =====================================================

function parseExpiry(value) {
  if (!value) return null;

  const text = String(value).trim().toUpperCase();

  const match = text.match(
    /^(\d{1,2})([A-Z]{3})(\d{4})$/
  );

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
      23,
      59,
      59
    );
  }

  const date = new Date(value);

  return Number.isNaN(date.getTime())
    ? null
    : date;
}

function getOptionExchange(symbol) {
  return symbol === "SENSEX" ? "BFO" : "NFO";
}

function getOptionExchangeType(symbol) {
  return symbol === "SENSEX" ? 4 : 2;
}

function selectOptionContracts(symbol) {
  const spot = safeNumber(marketData[symbol]?.price);

  if (!spot || !masterLoaded) return null;

  const exchange = getOptionExchange(symbol);

  const rows = instrumentMaster.filter(row =>
    row.exch_seg === exchange &&
    row.name === symbol &&
    row.instrumenttype === "OPTIDX"
  );

  if (!rows.length) return null;

  const today = new Date(
    `${todayIST()}T00:00:00+05:30`
  );

  const expiries = [
    ...new Set(
      rows.map(row => row.expiry).filter(Boolean)
    )
  ]
    .map(value => ({
      value,
      date: parseExpiry(value)
    }))
    .filter(x =>
      x.date &&
      new Date(
        x.date.getFullYear(),
        x.date.getMonth(),
        x.date.getDate()
      ) >= today
    )
    .sort((a, b) => a.date - b.date);

  if (!expiries.length) return null;

  const expiry = expiries[0].value;

  const expiryRows = rows.filter(
    row => row.expiry === expiry
  );

  const strikes = [
    ...new Set(
      expiryRows
        .map(row => safeNumber(row.strike) / 100)
        .filter(x => x > 0)
    )
  ].sort((a, b) => a - b);

  if (!strikes.length) return null;

  const strike = strikes.reduce(
    (best, current) =>
      Math.abs(current - spot) <
      Math.abs(best - spot)
        ? current
        : best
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

  const makeSide = row => ({
    symbol: row.symbol,
    token: String(row.token),
    lotSize: Math.floor(safeNumber(row.lotsize)),
    price: 0,
    livePrice: 0,
    previousClose: null,
    source: "WAITING",
    updatedAt: null
  });

  const CE = makeSide(ce);
  const PE = makeSide(pe);

  if (CE.lotSize <= 0 || PE.lotSize <= 0) {
    return null;
  }

  return {
    expiry,
    strike,
    CE,
    PE
  };
}

// =====================================================
// OPTION PREVIOUS CLOSE
// DISPLAY ONLY — NEVER USED FOR PAPER BUY/SELL
// =====================================================

async function fetchOptionPreviousClose(
  symbol,
  side,
  contract
) {
  if (!smartApi || !sessionData || !contract) {
    return null;
  }

  const cacheKey =
    `${symbol}:${side}:${contract.token}`;

  const cached = optionCloseCache.get(cacheKey);

  if (
    cached &&
    Date.now() - cached.fetchedAt < 15 * 60 * 1000
  ) {
    return cached.price;
  }

  try {
    const now = new Date();

    const from = new Date(
      now.getTime() - 10 * 86400000
    );

    const response = await smartApi.getCandleData({
      exchange: getOptionExchange(symbol),
      symboltoken: contract.token,
      interval: "ONE_DAY",
      fromdate: dateForAngel(from),
      todate: dateForAngel(now)
    });

    if (
      !response ||
      response.status !== true ||
      !Array.isArray(response.data) ||
      !response.data.length
    ) {
      return null;
    }

    const rows = response.data
      .map(row => ({
        time: new Date(row[0]).getTime(),
        close: safeNumber(row[4])
      }))
      .filter(row =>
        Number.isFinite(row.time) &&
        row.close > 0
      )
      .sort((a, b) => a.time - b.time);

    if (!rows.length) return null;

    const today = todayIST();

    const previousRows = rows.filter(row => {
      const localDate = new Intl.DateTimeFormat(
        "en-CA",
        { timeZone: "Asia/Kolkata" }
      ).format(new Date(row.time));

      return localDate < today;
    });

    if (!previousRows.length) return null;

    const price =
      previousRows[previousRows.length - 1].close;

    optionCloseCache.set(cacheKey, {
      price,
      fetchedAt: Date.now()
    });

    return price;

  } catch (error) {
    log(
      "[OPTION CLOSE ERROR]",
      symbol,
      side,
      error.message
    );

    return null;
  }
}

async function refreshOptionPreviousCloses() {
  for (const symbol of Object.keys(optionContracts)) {
    const contract = optionContracts[symbol];

    if (!contract) continue;

    for (const side of ["CE", "PE"]) {
      const selected = contract[side];

      if (!selected) continue;

      const close = await fetchOptionPreviousClose(
        symbol,
        side,
        selected
      );

      if (
        optionContracts[symbol]?.[side]?.token ===
        selected.token &&
        close !== null
      ) {
        optionData[symbol][side] = {
          ...optionData[symbol][side],
          previousClose: close,
          previousCloseSource: "ANGEL_ONE_DAILY_CANDLE"
        };
      }

      await sleep(300);
    }
  }

  sendSSE("options", optionData);
}

// =====================================================
// WEBSOCKET SUBSCRIPTIONS
// =====================================================

function subscribeGroup(exchangeType, tokens, label) {
  if (
    !marketSocket ||
    !socketConnected ||
    !tokens.length
  ) {
    return;
  }

  const unique = [
    ...new Set(tokens.map(String))
  ];

  try {
    marketSocket.fetchData({
      correlationID: makeCorrelation(),
      action: 1,
      mode: 1,
      exchangeType,
      tokens: unique
    });

    log(
      "[WS] Subscription requested:",
      label,
      unique.length
    );

  } catch (error) {
    log(
      "[WS SUBSCRIBE ERROR]",
      label,
      error.message
    );
  }
}

function subscribeIndexTokens() {
  subscribeGroup(
    1,
    [
      INDEXES.NIFTY.token,
      INDEXES.BANKNIFTY.token
    ],
    "NSE INDEX"
  );

  subscribeGroup(
    3,
    [INDEXES.SENSEX.token],
    "BSE INDEX"
  );
}

function subscribeOptionTokens() {
  const groups = {
    2: [],
    4: []
  };

  for (const symbol of Object.keys(optionContracts)) {
    const contract = optionContracts[symbol];

    if (!contract) continue;

    const type = getOptionExchangeType(symbol);

    groups[type].push(
      contract.CE.token,
      contract.PE.token
    );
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
        CE: { ...selected.CE },
        PE: { ...selected.PE }
      };

      changed = true;

      log(
        "[OPTIONS] Selected",
        symbol,
        selected.expiry,
        selected.strike,
        "lot sizes",
        selected.CE.lotSize,
        selected.PE.lotSize
      );
    }
  }

  if (changed && socketConnected) {
    subscribeOptionTokens();

    refreshOptionPreviousCloses().catch(error =>
      log("[OPTION CLOSE REFRESH]", error.message)
    );
  }

  return changed;
}

// =====================================================
// TICK PARSING
// =====================================================

function normalizeTick(tick) {
  if (!tick || typeof tick !== "object") {
    return null;
  }

  const token = String(
    tick.token ??
    tick.symbolToken ??
    tick.symboltoken ??
    ""
  );

  const raw = safeNumber(
    tick.last_traded_price ??
    tick.lastTradedPrice ??
    tick.ltp
  );

  if (!token || raw <= 0) return null;

  // SmartAPI WebSocket LTP commonly uses paise.
  const price = raw / 100;

  if (!Number.isFinite(price) || price <= 0) {
    return null;
  }

  return { token, price };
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

// =====================================================
// HANDLE LIVE MARKET TICKS
// =====================================================

function handleMarketTick(tick) {
  if (Array.isArray(tick)) {
    for (const item of tick) {
      handleMarketTick(item);
    }
    return;
  }

  const normalized = normalizeTick(tick);

  if (!normalized) return;

  const { token, price } = normalized;

  lastTickAt = isoNow();

  let marketChanged = false;
  let optionChanged = false;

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

    if (item.previousPrice > 0) {
      item.change = round(
        price - item.previousPrice
      );

      item.changePercent = round(
        item.change / item.previousPrice * 100
      );
    }

    addTickHistory(symbol, price);

    marketChanged = true;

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

      const old = optionData[symbol][side] || {};

      optionData[symbol][side] = {
        ...old,
        ...selected,
        price,
        livePrice: price,
        source: "ANGEL_ONE_WEBSOCKET",
        updatedAt: isoNow()
      };

      optionChanged = true;
    }
  }

  if (marketChanged) {
    sendSSE("market", getMarketSnapshot());
  }

  if (optionChanged) {
    updatePaperPositions();

    sendSSE("options", optionData);
    sendSSE("paper", getPaperSummary());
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

      reconnectDelay = Math.min(
        reconnectDelay * 2,
        60000
      );

      scheduleReconnect();
    }

  }, delay);
}

async function connectMarketSocket() {
  if (socketConnecting || socketConnected) {
    return;
  }

  if (!sessionData) {
    await loginAngelOne();
  }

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
      if (generation === socketGeneration) {
        handleMarketTick(tick);
      }
    });

    ws.on("error", error => {
      if (generation !== socketGeneration) return;

      lastSocketError =
        error?.message || String(error);

      log("[WS ERROR]", lastSocketError);
    });

    ws.on("close", () => {
      if (generation !== socketGeneration) return;

      log("[WS] Closed");

      socketConnected = false;
      socketConnecting = false;
      marketSocket = null;

      sendSSE("connection", {
        connected: false
      });

      scheduleReconnect();
    });

    await ws.connect();

    if (generation !== socketGeneration) {
      try {
        ws.close();
      } catch (_) {}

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

    refreshOptionPreviousCloses().catch(error =>
      log("[OPTION CLOSE REFRESH]", error.message)
    );

    sendSSE("connection", {
      connected: true
    });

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
    try {
      old.close();
    } catch (_) {}
  }

  await loginAngelOne();
  await connectMarketSocket();
}

// =====================================================
// HISTORICAL CANDLES
// =====================================================

async function fetchCandles(
  symbol,
  interval,
  days = 5,
  exchangeOverride = null,
  tokenOverride = null
) {
  if (!smartApi || !sessionData) {
    throw new Error("Angel session unavailable");
  }

  const info = INDEXES[symbol];

  if (!info && (!exchangeOverride || !tokenOverride)) {
    throw new Error("Invalid symbol");
  }

  const now = new Date();

  const from = new Date(
    now.getTime() - days * 86400000
  );

  const response = await smartApi.getCandleData({
    exchange: exchangeOverride || info.exchange,
    symboltoken: tokenOverride || info.token,
    interval,
    fromdate: dateForAngel(from),
    todate: dateForAngel(now)
  });

  if (!response || response.status !== true) {
    throw new Error(
      response?.message || "Candle API failed"
    );
  }

  return (response.data || [])
    .map(row => ({
      time: Math.floor(
        new Date(row[0]).getTime() / 1000
      ),
      date: row[0],
      open: safeNumber(row[1]),
      high: safeNumber(row[2]),
      low: safeNumber(row[3]),
      close: safeNumber(row[4]),
      volume: safeNumber(row[5])
    }))
    .filter(c =>
      c.time > 0 &&
      c.close > 0
    )
    .sort((a, b) => a.time - b.time);
}

// =====================================================
// DAILY DATA
// HISTORICAL CLOSE IS NEVER LABELLED AS LIVE
// =====================================================

async function refreshDailyData(symbol) {
  try {
    const candles = await fetchCandles(
      symbol,
      "ONE_DAY",
      15
    );

    if (!candles.length) return;

    dailyCandleCache[symbol] = candles;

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

    } else if (last) {
      item.officialClose = last.close;
      item.closeDate = String(last.date).slice(0, 10);
    }

    if (previous) {
      item.previousPrice = previous.close;
    }

    const comparisonPrice =
      item.source === "ANGEL_ONE_WEBSOCKET" &&
      isFreshTimestamp(item.updatedAt)
        ? item.price
        : (item.officialClose || item.lastAvailablePrice);

    if (
      comparisonPrice > 0 &&
      item.previousPrice > 0
    ) {
      item.change = round(
        comparisonPrice - item.previousPrice
      );

      item.changePercent = round(
        item.change / item.previousPrice * 100
      );
    }

    sendSSE("market", getMarketSnapshot());

  } catch (error) {
    log(
      "[DAILY DATA ERROR]",
      symbol,
      error.message
    );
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
// INDICATOR HISTORY
// =====================================================

async function refreshIndicatorData(symbol) {
  try {
    const candles = await fetchCandles(
      symbol,
      "ONE_MINUTE",
      INDICATOR_HISTORY_DAYS
    );

    if (!candles.length) {
      log("[INDICATOR] No candles:", symbol);
      return;
    }

    indicatorCandleCache[symbol] = candles;

    log(
      "[INDICATOR HISTORY]",
      symbol,
      candles.length,
      "ONE_MINUTE candles"
    );

  } catch (error) {
    log(
      "[INDICATOR HISTORY ERROR]",
      symbol,
      error.message
    );
  }
}

async function refreshAllIndicatorData() {
  if (!sessionData) return;

  for (const symbol of Object.keys(INDEXES)) {
    await refreshIndicatorData(symbol);
    await sleep(700);
  }

  sendSSE("market", getMarketSnapshot());
}

// =====================================================
// TECHNICAL INDICATORS
// =====================================================

function calculateEMA(values, period) {
  if (!Array.isArray(values) || values.length < period) {
    return null;
  }

  const multiplier = 2 / (period + 1);

  let ema = values
    .slice(0, period)
    .reduce((sum, value) => sum + value, 0) / period;

  for (let i = period; i < values.length; i++) {
    ema =
      (values[i] - ema) * multiplier + ema;
  }

  return round(ema, 2);
}

function calculateEMAArray(values, period) {
  const result = new Array(values.length).fill(null);

  if (values.length < period) {
    return result;
  }

  const multiplier = 2 / (period + 1);

  let ema = values
    .slice(0, period)
    .reduce((sum, value) => sum + value, 0) / period;

  result[period - 1] = ema;

  for (let i = period; i < values.length; i++) {
    ema =
      (values[i] - ema) * multiplier + ema;

    result[i] = ema;
  }

  return result;
}

function calculateRSI(values, period = 14) {
  if (values.length <= period) {
    return null;
  }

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

    avgGain =
      (avgGain * (period - 1) +
        Math.max(diff, 0)) / period;

    avgLoss =
      (avgLoss * (period - 1) +
        Math.max(-diff, 0)) / period;
  }

  if (avgLoss === 0) return 100;

  return round(
    100 - 100 / (1 + avgGain / avgLoss),
    2
  );
}

function calculateMACD(values) {
  if (values.length < 35) {
    return null;
  }

  const fast = calculateEMAArray(values, 12);
  const slow = calculateEMAArray(values, 26);

  const macdValues = [];
  let current = null;

  for (let i = 0; i < values.length; i++) {
    if (fast[i] !== null && slow[i] !== null) {
      current = fast[i] - slow[i];
      macdValues.push(current);
    }
  }

  if (current === null || macdValues.length < 9) {
    return null;
  }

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

  const todays = candles.filter(c => {
    const d = new Date(c.date);

    return Number.isFinite(d.getTime()) &&
      new Intl.DateTimeFormat(
        "en-CA",
        { timeZone: "Asia/Kolkata" }
      ).format(d) === today;
  });

  if (!todays.length) return null;

  let totalPV = 0;
  let totalVolume = 0;

  for (const candle of todays) {
    const typical =
      (
        candle.high +
        candle.low +
        candle.close
      ) / 3;

    const volume = safeNumber(candle.volume);

    if (volume <= 0) continue;

    totalPV += typical * volume;
    totalVolume += volume;
  }

  return totalVolume > 0
    ? round(totalPV / totalVolume, 2)
    : null;
}

function getIndicators(symbol) {
  const candles =
    indicatorCandleCache[symbol] || [];

  const values = candles.map(c => c.close);

  const item = marketData[symbol];

  const liveIsFresh =
    marketOpen() &&
    item.source === "ANGEL_ONE_WEBSOCKET" &&
    safeNumber(item.price) > 0 &&
    isFreshTimestamp(item.updatedAt);

  if (liveIsFresh && values.length) {
    values[values.length - 1] = item.price;
  }

  return {
    EMA9: calculateEMA(values, 9),
    EMA21: calculateEMA(values, 21),
    EMA50: calculateEMA(values, 50),

    RSI14: calculateRSI(values, 14),

    MACD: calculateMACD(values),

    VWAP: calculateVWAP(candles),

    source: "ANGEL_ONE_ONE_MINUTE_HISTORICAL_CANDLES",

    candleInterval: "ONE_MINUTE",

    candleCount: candles.length,

    livePriceUsed: liveIsFresh,

    updatedAt: candles.length
      ? candles[candles.length - 1].date
      : null
  };
}

// =====================================================
// PAPER TRADING
// QUANTITY = LOTS
// =====================================================

function getOptionPrice(symbol, side) {
  return safeNumber(
    optionData[symbol]?.[side]?.livePrice
  );
}

function updatePaperPositions() {
  for (const position of paperTrading.positions) {
    const ltp = getOptionPrice(
      position.symbol,
      position.side
    );

    if (ltp > 0) {
      position.ltp = ltp;

      position.pnl = round(
        (ltp - position.entryPrice) *
        position.totalUnits
      );
    }
  }
}

function getPaperSummary() {
  updatePaperPositions();

  const unrealizedPnL =
    paperTrading.positions.reduce(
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

// =====================================================
// PAPER BUY
// =====================================================

app.post("/api/paper/buy", (req, res) => {
  const symbol = String(
    req.body.symbol || ""
  ).toUpperCase();

  const side = String(
    req.body.side || ""
  ).toUpperCase();

  // User input is LOT COUNT.
  const lots = Math.floor(
    safeNumber(req.body.quantity, 0)
  );

  if (
    !INDEXES[symbol] ||
    !["CE", "PE"].includes(side)
  ) {
    return res.status(400).json({
      success: false,
      error: "Invalid symbol or option side"
    });
  }

  if (lots <= 0 || lots > 10000) {
    return res.status(400).json({
      success: false,
      error: "Invalid lot quantity"
    });
  }

  if (!marketOpen()) {
    return res.status(403).json({
      success: false,
      error: "Market is closed. Paper buying is allowed only during market hours."
    });
  }

  if (!socketConnected) {
    return res.status(503).json({
      success: false,
      error: "Live WebSocket is disconnected"
    });
  }

  const contract = optionContracts[symbol];

  if (!contract || !contract[side]) {
    return res.status(400).json({
      success: false,
      error: "Option contract unavailable"
    });
  }

  const lotSize = Math.floor(
    safeNumber(contract[side].lotSize)
  );

  if (lotSize <= 0) {
    return res.status(400).json({
      success: false,
      error: "Valid option lot size unavailable. Paper BUY blocked."
    });
  }

  if (!hasFreshOptionPrice(symbol, side)) {
    return res.status(400).json({
      success: false,
      error: "Fresh live option premium unavailable. Historical close cannot be used for paper buying."
    });
  }

  const price = getOptionPrice(symbol, side);

  const totalUnits = lots * lotSize;

  const total = price * totalUnits;

  if (!Number.isFinite(total) || total <= 0) {
    return res.status(400).json({
      success: false,
      error: "Invalid order value"
    });
  }

  if (total > paperTrading.balance) {
    return res.status(400).json({
      success: false,
      error: "Insufficient paper balance",
      requiredBalance: round(total),
      availableBalance: round(paperTrading.balance),
      lots,
      lotSize,
      totalUnits
    });
  }

  paperTrading.balance = round(
    paperTrading.balance - total
  );

  const position = {
    id: paperTrading.nextId++,

    symbol,
    side,

    optionSymbol: contract[side].symbol,

    lots,
    lotSize,
    totalUnits,

    quantity: lots,

    entryPrice: price,
    ltp: price,

    investedAmount: round(total),

    pnl: 0,

    createdAt: isoNow()
  };

  paperTrading.positions.push(position);

  paperTrading.history.unshift({
    type: "BUY",
    ...position
  });

  sendSSE("paper", getPaperSummary());

  return res.json({
    success: true,
    position,
    summary: getPaperSummary()
  });
});

// =====================================================
// PAPER SELL
// =====================================================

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

  if (!marketOpen()) {
    return res.status(403).json({
      success: false,
      error: "Market is closed. Fresh live price is required to close a paper position."
    });
  }

  if (!socketConnected) {
    return res.status(503).json({
      success: false,
      error: "Live WebSocket is disconnected"
    });
  }

  if (
    !hasFreshOptionPrice(
      position.symbol,
      position.side
    )
  ) {
    return res.status(400).json({
      success: false,
      error: "Fresh live option premium unavailable. Historical close cannot be used for paper selling."
    });
  }

  const price = getOptionPrice(
    position.symbol,
    position.side
  );

  const totalUnits = Math.floor(
    safeNumber(position.totalUnits || position.quantity)
  );

  if (totalUnits <= 0) {
    return res.status(400).json({
      success: false,
      error: "Invalid position unit count"
    });
  }

  const proceeds = price * totalUnits;

  const pnl = round(
    (price - position.entryPrice) * totalUnits
  );

  paperTrading.balance = round(
    paperTrading.balance + proceeds
  );

  paperTrading.positions.splice(index, 1);

  const closed = {
    ...position,
    exitPrice: price,
    exitAmount: round(proceeds),
    pnl,
    closedAt: isoNow()
  };

  paperTrading.history.unshift({
    type: "SELL",
    ...closed
  });

  sendSSE("paper", getPaperSummary());

  return res.json({
    success: true,
    closed,
    summary: getPaperSummary()
  });
});

// =====================================================
// PAPER API
// =====================================================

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

    const requested = String(
      req.query.interval || "FIVE_MINUTE"
    ).toUpperCase();

    const aliases = {
      "1M": "ONE_MINUTE",
      "1MIN": "ONE_MINUTE",
      "ONE_MINUTE": "ONE_MINUTE",

      "3M": "THREE_MINUTE",
      "3MIN": "THREE_MINUTE",
      "THREE_MINUTE": "THREE_MINUTE",

      "5M": "FIVE_MINUTE",
      "5MIN": "FIVE_MINUTE",
      "FIVE_MINUTE": "FIVE_MINUTE",

      "10M": "TEN_MINUTE",
      "TEN_MINUTE": "TEN_MINUTE",

      "15M": "FIFTEEN_MINUTE",
      "15MIN": "FIFTEEN_MINUTE",
      "FIFTEEN_MINUTE": "FIFTEEN_MINUTE",

      "30M": "THIRTY_MINUTE",
      "THIRTY_MINUTE": "THIRTY_MINUTE",

      "1H": "ONE_HOUR",
      "60M": "ONE_HOUR",
      "ONE_HOUR": "ONE_HOUR",

      "1D": "ONE_DAY",
      "ONE_DAY": "ONE_DAY"
    };

    const interval = aliases[requested];

    if (!INDEXES[symbol]) {
      return res.status(400).json({
        success: false,
        error: "Invalid symbol"
      });
    }

    if (!interval) {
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

    return res.json({
      success: true,
      symbol,
      interval,
      count: candles.length,
      candles
    });

  } catch (error) {
    log("[CANDLE ERROR]", error.message);

    return res.status(502).json({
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

    realOrdersEnabled: REAL_ORDERS_ENABLED,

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

  res.setHeader(
    "X-Accel-Buffering",
    "no"
  );

  res.flushHeaders?.();

  sseClients.add(res);

  res.write(
    `event: market\ndata: ${JSON.stringify(getMarketSnapshot())}\n\n`
  );

  res.write(
    `event: options\ndata: ${JSON.stringify(optionData)}\n\n`
  );

  res.write(
    `event: paper\ndata: ${JSON.stringify(getPaperSummary())}\n\n`
  );

  res.write(
    `event: connection\ndata: ${JSON.stringify({ connected: socketConnected })}\n\n`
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

    return res.json({
      success: true,
      message: "Reconnect initiated/completed"
    });

  } catch (error) {
    return res.status(500).json({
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

    await refreshAllIndicatorData();

    await refreshOptionPreviousCloses();

  } catch (error) {
    log("[STARTUP ERROR]", error.message);

    scheduleReconnect();
  }

  // Instrument master and option contract refresh.
  setInterval(async () => {
    if (!masterLoaded) {
      await loadInstrumentMaster();
    }

    if (socketConnected) {
      refreshOptionContracts();
    }
  }, 60000);

  // Daily data refresh.
  setInterval(() => {
    if (sessionData) {
      refreshAllDailyData();
    }
  }, 300000);

  // Indicator candle refresh.
  setInterval(() => {
    if (sessionData) {
      refreshAllIndicatorData();
    }
  }, 300000);

  // Historical option close refresh.
  setInterval(() => {
    if (sessionData && optionContracts) {
      refreshOptionPreviousCloses().catch(error =>
        log("[OPTION CLOSE TIMER]", error.message)
      );
    }
  }, 900000);

  // SSE updates.
  setInterval(() => {
    sendSSE("market", getMarketSnapshot());
    sendSSE("options", optionData);
    sendSSE("paper", getPaperSummary());
  }, 5000);

  // Reconnect monitor.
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

// =====================================================
// SERVER START
// =====================================================

const server = app.listen(PORT, () => {
  console.log("");

  console.log("======================================");
  console.log(" AARADHYA TRADING BOT V15");
  console.log(" PAPER TRADING ONLY");
  console.log(" REAL ORDERS: DISABLED");
  console.log(" PAPER QUANTITY: LOTS");
  console.log(" INDICATORS: ONE MINUTE HISTORY");
  console.log(" PORT:", PORT);
  console.log("======================================");

  startSystem().catch(error => {
    log("[FATAL STARTUP]", error.message);
  });
});

// =====================================================
// PROCESS ERROR HANDLING
// =====================================================

process.on("unhandledRejection", error => {
  log(
    "[UNHANDLED REJECTION]",
    error?.message || error
  );
});

process.on("uncaughtException", error => {
  log(
    "[UNCAUGHT EXCEPTION]",
    error.message
  );
});

process.on("SIGTERM", () => {
  log("[SYSTEM] SIGTERM");

  clearReconnectTimer();

  try {
    if (marketSocket) {
      marketSocket.close();
    }
  } catch (_) {}

  server.close(() => {
    process.exit(0);
  });
});
