
require("dotenv").config();

const express = require("express");
const path = require("path");
const crypto = require("crypto");
const https = require("https");
const { SmartAPI, WebSocketV2 } = require("smartapi-javascript");
const { authenticator } = require("otplib");

const app = express();
const PORT = Number(process.env.PORT) || 3000;

const VERSION = "V14";
const REAL_ORDERS_ENABLED = false;

if (REAL_ORDERS_ENABLED !== false) {
  throw new Error("Real trading is disabled.");
}

app.use(express.json({ limit: "100kb" }));
app.use(express.static(path.join(__dirname, "public")));
app.disable("x-powered-by");

// =====================================================
// ANGEL ONE CONFIGURATION
// =====================================================

const CONFIG = {
  apiKey: process.env.ANGEL_API_KEY,
  clientCode:
    process.env.ANGEL_CLIENT_CODE || process.env.ANGEL_CLIENT_ID,
  password:
    process.env.ANGEL_PASSWORD || process.env.ANGEL_PIN,
  totpSecret: process.env.ANGEL_TOTP_SECRET
};

const MARKETS = {
  NIFTY: {
    token: "99926000",
    exchangeType: 1,
    exchange: "NSE"
  },
  BANKNIFTY: {
    token: "99926009",
    exchangeType: 1,
    exchange: "NSE"
  },
  SENSEX: {
    token: "99919000",
    exchangeType: 3,
    exchange: "BSE"
  }
};

const MARKET_STALE_MS = 15000;
const OPTION_STALE_MS = 20000;

// =====================================================
// GLOBAL STATE
// =====================================================

let smartApi = null;
let sessionData = null;
let loginPromise = null;

let marketSocket = null;
let socketConnected = false;
let socketConnecting = false;
let intentionalSocketClose = false;
let reconnectTimer = null;
let reconnectAttempts = 0;
let socketGeneration = 0;

let optionMaster = [];
let optionContracts = {};
let optionRefreshPromise = null;
let lastOptionRefresh = 0;

const clients = new Set();

const marketData = {};

for (const symbol of Object.keys(MARKETS)) {
  marketData[symbol] = {
    symbol,
    price: 0,
    open: 0,
    high: 0,
    low: 0,
    previousClose: 0,
    change: 0,
    changePercent: 0,
    volume: 0,
    lastUpdate: null,
    source: "waiting",
    stale: true,
    history: []
  };
}

const optionData = {};

for (const symbol of Object.keys(MARKETS)) {
  optionData[symbol] = {
    expiry: null,
    strike: null,
    CE: null,
    PE: null,
    lastUpdate: null
  };
}

const paperTrading = {
  enabled: false,
  emergencyStop: false,
  balance: 100000,
  initialBalance: 100000,
  totalProfit: 0,
  totalTrades: 0,
  winningTrades: 0,
  losingTrades: 0,
  position: null,
  trades: [],
  settings: {
    riskPercent: 1,
    riskReward: 2,
    quantity: 1
  },
  updatedAt: new Date().toISOString()
};

// =====================================================
// HELPERS
// =====================================================

function nowISO() {
  return new Date().toISOString();
}

function number(value, fallback = 0) {
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function fresh(timestamp, maxAge) {
  if (!timestamp) return false;
  const age = Date.now() - new Date(timestamp).getTime();
  return age >= 0 && age <= maxAge;
}

function sanitizeError(error) {
  return String(error?.message || error || "Unknown error")
    .replace(/[\r\n]/g, " ")
    .slice(0, 250);
}

function marketFresh(symbol) {
  return !!marketData[symbol] &&
    fresh(marketData[symbol].lastUpdate, MARKET_STALE_MS);
}

function marketPrice(symbol) {
  return number(marketData[symbol]?.price);
}

// =====================================================
// SERVER SENT EVENTS
// =====================================================

function broadcast(event, data) {
  const message =
    `event: ${event}\n` +
    `data: ${JSON.stringify(data)}\n\n`;

  for (const client of clients) {
    try {
      if (!client.destroyed && client.writable) {
        client.write(message);
      } else {
        clients.delete(client);
      }
    } catch {
      clients.delete(client);
    }
  }
}

app.get("/api/live-stream", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache, no-transform");
  res.setHeader("Connection", "keep-alive");
  res.flushHeaders?.();

  res.write(`event: connected\ndata: ${JSON.stringify({
    version: VERSION,
    connected: socketConnected
  })}\n\n`);

  clients.add(res);

  const heartbeat = setInterval(() => {
    if (res.destroyed) {
      clearInterval(heartbeat);
      clients.delete(res);
      return;
    }

    res.write(": heartbeat\n\n");
  }, 20000);

  req.on("close", () => {
    clearInterval(heartbeat);
    clients.delete(res);
  });
});

// =====================================================
// ANGEL ONE LOGIN AND FEED TOKEN
// =====================================================

async function loginAngelOne() {
  if (sessionData?.jwtToken && sessionData?.feedToken) {
    return true;
  }

  if (loginPromise) {
    return loginPromise;
  }

  loginPromise = (async () => {
    try {
      if (
        !CONFIG.apiKey ||
        !CONFIG.clientCode ||
        !CONFIG.password ||
        !CONFIG.totpSecret
      ) {
        throw new Error("Angel One credentials missing");
      }

      smartApi = new SmartAPI({
        api_key: CONFIG.apiKey
      });

      const otp = authenticator.generate(CONFIG.totpSecret);

      const response = await smartApi.generateSession(
        CONFIG.clientCode,
        CONFIG.password,
        otp
      );

      if (!response?.status || !response?.data?.jwtToken) {
        throw new Error("Angel One login failed");
      }

      const feedToken = await smartApi.getfeedToken();

      if (!feedToken) {
        throw new Error("Feed Token unavailable");
      }

      sessionData = {
        jwtToken: response.data.jwtToken,
        refreshToken: response.data.refreshToken,
        feedToken
      };

      console.log("[ANGEL] Login successful");
      console.log("[ANGEL] Feed Token received");

      return true;

    } catch (error) {
      sessionData = null;
      console.error("[ANGEL LOGIN ERROR]", sanitizeError(error));
      return false;

    } finally {
      loginPromise = null;
    }
  })();

  return loginPromise;
}

// =====================================================
// WEBSOCKET SUBSCRIPTION
// =====================================================

function subscribeMarketTokens(socket) {
  const grouped = {};

  for (const market of Object.values(MARKETS)) {
    const type = market.exchangeType;

    if (!grouped[type]) grouped[type] = [];

    grouped[type].push(market.token);
  }

  for (const [exchangeType, tokens] of Object.entries(grouped)) {
    socket.fetchData({
      correlationID: "AARADHYA_IDX_" + exchangeType,
      action: 1,
      mode: 1,
      exchangeType: Number(exchangeType),
      tokens
    });

    console.log(
      "[WS] Market subscription requested:",
      exchangeType
    );
  }
}

function subscribeOptionTokens() {
  if (!marketSocket || !socketConnected) return;

  const grouped = {};

  for (const symbol of Object.keys(optionContracts)) {
    const contracts = optionContracts[symbol];

    for (const side of ["CE", "PE"]) {
      const token = contracts?.[side]?.token;

      if (!token) continue;

      const exchangeType = symbol === "SENSEX" ? 4 : 2;

      if (!grouped[exchangeType]) {
        grouped[exchangeType] = [];
      }

      grouped[exchangeType].push(String(token));
    }
  }

  for (const [exchangeType, tokens] of Object.entries(grouped)) {
    try {
      marketSocket.fetchData({
        correlationID: "AARADHYA_OPT_" + exchangeType,
        action: 1,
        mode: 1,
        exchangeType: Number(exchangeType),
        tokens
      });

      console.log(
        "[OPTIONS] Subscription requested:",
        exchangeType,
        tokens.length
      );

    } catch (error) {
      console.error("[OPTIONS SUBSCRIBE]", sanitizeError(error));
    }
  }
}

// =====================================================
// WEBSOCKET RECONNECT
// =====================================================

function scheduleReconnect() {
  if (intentionalSocketClose || reconnectTimer) return;

  reconnectAttempts++;

  const delay = Math.min(
    5000 * Math.min(reconnectAttempts, 6),
    30000
  );

  console.log(`[WS] Reconnect scheduled in ${delay}ms`);

  reconnectTimer = setTimeout(async () => {
    reconnectTimer = null;
    await connectMarketSocket();
  }, delay);
}

function closeMarketSocket() {
  intentionalSocketClose = true;
  socketGeneration++;

  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }

  socketConnected = false;
  socketConnecting = false;

  const oldSocket = marketSocket;
  marketSocket = null;

  if (oldSocket) {
    try {
      oldSocket.close();
    } catch {}
  }

  intentionalSocketClose = false;
}

async function connectMarketSocket() {
  if (socketConnected || socketConnecting) {
    return socketConnected;
  }

  const loggedIn = await loginAngelOne();

  if (!loggedIn || !sessionData?.feedToken) {
    console.log("[WS] Login or Feed Token unavailable");
    return false;
  }

  socketConnecting = true;
  intentionalSocketClose = false;

  const generation = ++socketGeneration;

  let socket;

  try {
    socket = new WebSocketV2({
      jwttoken: sessionData.jwtToken,
      apikey: CONFIG.apiKey,
      clientcode: CONFIG.clientCode,
      feedtype: sessionData.feedToken
    });

    marketSocket = socket;

    // Register tick listener before connecting.
    socket.on("tick", message => {
      if (marketSocket !== socket) return;
      handleMarketTick(message);
    });

    socket.on("error", error => {
      console.error("[WS ERROR]", sanitizeError(error));

      if (marketSocket !== socket) return;

      socketConnected = false;
      socketConnecting = false;
    });

    socket.on("close", () => {
      if (marketSocket !== socket) return;

      marketSocket = null;
      socketConnected = false;
      socketConnecting = false;

      console.log("[WS] Disconnected");

      if (!intentionalSocketClose) {
        scheduleReconnect();
      }
    });

    // SDK's documented connection method returns a Promise.
    await socket.connect();

    if (generation !== socketGeneration || marketSocket !== socket) {
      try {
        socket.close();
      } catch {}
      return false;
    }

    socketConnected = true;
    socketConnecting = false;
    reconnectAttempts = 0;

    console.log("[WS] Connected successfully");

    try {
      subscribeMarketTokens(socket);
    } catch (error) {
      console.error("[WS SUBSCRIBE]", sanitizeError(error));
    }

    refreshOptionContracts(true)
      .then(() => subscribeOptionTokens())
      .catch(error => {
        console.error("[OPTIONS]", sanitizeError(error));
      });

    return true;

  } catch (error) {
    console.error("[WS CONNECT ERROR]", sanitizeError(error));

    if (generation === socketGeneration) {
      socketConnected = false;
      socketConnecting = false;

      if (marketSocket === socket) {
        marketSocket = null;
      }
    }

    scheduleReconnect();
    return false;
  }
}

// =====================================================
// MARKET TICK PROCESSING
// =====================================================

function updateMarketPrice(symbol, price, tick = {}) {
  const item = marketData[symbol];

  if (!item || !Number.isFinite(price) || price <= 0) return;

  item.price = price;
  item.lastUpdate = nowISO();
  item.source = "angel-one-websocket";
  item.stale = false;

  if (tick.open_price_of_the_day !== undefined) {
    item.open = number(tick.open_price_of_the_day) / 100;
  }

  if (tick.high_price_of_the_day !== undefined) {
    item.high = number(tick.high_price_of_the_day) / 100;
  }

  if (tick.low_price_of_the_day !== undefined) {
    item.low = number(tick.low_price_of_the_day) / 100;
  }

  if (tick.closed_price !== undefined) {
    item.previousClose = number(tick.closed_price) / 100;
  }

  if (tick.volume_trade_for_the_day !== undefined) {
    item.volume = number(tick.volume_trade_for_the_day);
  }

  if (item.previousClose > 0) {
    item.change = price - item.previousClose;
    item.changePercent =
      (item.change / item.previousClose) * 100;
  }

  item.history.push({
    time: Date.now(),
    price
  });

  if (item.history.length > 1500) {
    item.history.splice(0, item.history.length - 1500);
  }

  checkPaperPosition(symbol);

  broadcast("market", {
    symbol,
    data: item
  });
}

function handleMarketTick(message) {
  let tick = message;

  if (typeof tick === "string") {
    try {
      tick = JSON.parse(tick);
    } catch {
      return;
    }
  }

  if (Array.isArray(tick)) {
    tick.forEach(handleMarketTick);
    return;
  }

  if (!tick || typeof tick !== "object") return;

  const token = String(
    tick.token ||
    tick.symbolToken ||
    tick.instrument_token ||
    ""
  );

  const rawPrice = number(
    tick.last_traded_price ??
    tick.ltp ??
    tick.lastTradedPrice
  );

  if (!token || rawPrice <= 0) return;

  // SmartAPI WebSocket V2 prices are paise-scaled.
  const price = rawPrice / 100;

  for (const [symbol, market] of Object.entries(MARKETS)) {
    if (token === market.token) {
      updateMarketPrice(symbol, price, tick);
      return;
    }
  }

  updateOptionPrice(token, price);
}

// =====================================================
// OPTION MASTER DOWNLOAD
// =====================================================

function downloadJSON(url) {
  return new Promise((resolve, reject) => {
    https.get(url, response => {
      if (response.statusCode !== 200) {
        response.resume();
        return reject(
          new Error("Master HTTP " + response.statusCode)
        );
      }

      let body = "";

      response.setEncoding("utf8");

      response.on("data", chunk => {
        body += chunk;

        if (body.length > 150 * 1024 * 1024) {
          response.destroy(new Error("Master file too large"));
        }
      });

      response.on("end", () => {
        try {
          resolve(JSON.parse(body));
        } catch {
          reject(new Error("Invalid master JSON"));
        }
      });

      response.on("error", reject);

    }).on("error", reject);
  });
}

async function downloadOptionMaster() {
  try {
    const url =
      "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json";

    const rows = await downloadJSON(url);

    if (!Array.isArray(rows)) {
      throw new Error("Invalid instrument master");
    }

    optionMaster = rows;

    console.log(
      "[OPTIONS] Instrument master loaded:",
      rows.length
    );

    return true;

  } catch (error) {
    console.error("[OPTIONS MASTER]", sanitizeError(error));
    return false;
  }
}

// =====================================================
// OPTION CONTRACT SELECTION
// =====================================================

function istDateKey(date = new Date()) {
  const parts = new Intl.DateTimeFormat("en-GB", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit"
  }).formatToParts(date);

  const obj = {};

  for (const part of parts) {
    obj[part.type] = part.value;
  }

  return `${obj.year}-${obj.month}-${obj.day}`;
}

function parseExpiry(value) {
  if (!value) return null;

  const text = String(value).trim();

  const months = {
    JAN: "01", FEB: "02", MAR: "03",
    APR: "04", MAY: "05", JUN: "06",
    JUL: "07", AUG: "08", SEP: "09",
    OCT: "10", NOV: "11", DEC: "12"
  };

  const match = text.match(/^(\d{2})([A-Z]{3})(\d{4})$/);

  if (match) {
    const month = months[match[2]];
    if (!month) return null;

    return `${match[3]}-${month}-${match[1]}`;
  }

  const dateMatch = text.match(/^(\d{2})-(\d{2})-(\d{4})$/);

  if (dateMatch) {
    return `${dateMatch[3]}-${dateMatch[2]}-${dateMatch[1]}`;
  }

  return null;
}

function getExpiries(symbol) {
  const exchange = symbol === "SENSEX" ? "BFO" : "NFO";
  const today = istDateKey();

  const result = new Set();

  for (const row of optionMaster) {
    if (
      row.exch_seg !== exchange ||
      row.instrumenttype !== "OPTIDX" ||
      String(row.name).toUpperCase() !== symbol
    ) continue;

    const expiry = parseExpiry(row.expiry);

    if (expiry && expiry >= today) {
      result.add(expiry);
    }
  }

  return [...result].sort();
}

function getStrike(row) {
  const raw = number(row.strike);
  return raw > 0 ? raw / 100 : 0;
}

function findATM(symbol, expiry, spot) {
  const exchange = symbol === "SENSEX" ? "BFO" : "NFO";

  const step =
    symbol === "NIFTY" ? 50 : 100;

  const strike = Math.round(spot / step) * step;

  const matches = optionMaster.filter(row => {
    return (
      row.exch_seg === exchange &&
      row.instrumenttype === "OPTIDX" &&
      String(row.name).toUpperCase() === symbol &&
      parseExpiry(row.expiry) === expiry &&
      Math.abs(getStrike(row) - strike) < 0.01
    );
  });

  return {
    strike,
    CE: matches.find(row => String(row.symbol).endsWith("CE")) || null,
    PE: matches.find(row => String(row.symbol).endsWith("PE")) || null
  };
}

async function refreshOptionContracts(force = false) {
  if (optionRefreshPromise) {
    return optionRefreshPromise;
  }

  if (!force && Date.now() - lastOptionRefresh < 60000) {
    return true;
  }

  optionRefreshPromise = (async () => {
    try {
      if (!optionMaster.length) {
        const loaded = await downloadOptionMaster();
        if (!loaded) return false;
      }

      for (const symbol of Object.keys(MARKETS)) {
        const spot = marketPrice(symbol);
        if (!spot) continue;

        const expiries = getExpiries(symbol);
        if (!expiries.length) continue;

        const expiry = expiries[0];
        const found = findATM(symbol, expiry, spot);

        if (!found.CE || !found.PE) {
          console.log("[OPTIONS] Contracts unavailable:", symbol);
          continue;
        }

        const old = optionContracts[symbol];

        const changed =
          old?.CE?.token !== found.CE.token ||
          old?.PE?.token !== found.PE.token;

        optionContracts[symbol] = {
          expiry,
          strike: found.strike,
          CE: found.CE,
          PE: found.PE
        };

        if (changed) {
          optionData[symbol] = {
            expiry,
            strike: found.strike,
            CE: {
              symbol: found.CE.symbol,
              token: String(found.CE.token),
              price: 0,
              previousPrice: 0,
              lastUpdate: null,
              signal: "WAIT",
              stale: true
            },
            PE: {
              symbol: found.PE.symbol,
              token: String(found.PE.token),
              price: 0,
              previousPrice: 0,
              lastUpdate: null,
              signal: "WAIT",
              stale: true
            },
            lastUpdate: null
          };
        }
      }

      lastOptionRefresh = Date.now();

      broadcast("options", optionData);

      return true;

    } catch (error) {
      console.error("[OPTIONS REFRESH]", sanitizeError(error));
      return false;

    } finally {
      optionRefreshPromise = null;
    }
  })();

  return optionRefreshPromise;
}

// =====================================================
// OPTION LIVE PRICE
// =====================================================

function optionSignal(current, previous) {
  if (!current || !previous) return "WAIT";

  const change = ((current - previous) / previous) * 100;

  if (change >= 0.5) return "BUY";
  if (change <= -0.5) return "SELL";

  return "WAIT";
}

function updateOptionPrice(token, price) {
  if (!token || price <= 0) return;

  for (const symbol of Object.keys(optionContracts)) {
    const contracts = optionContracts[symbol];
    const data = optionData[symbol];

    for (const side of ["CE", "PE"]) {
      const contract = contracts?.[side];
      const option = data?.[side];

      if (
        !contract ||
        !option ||
        String(contract.token) !== String(token)
      ) continue;

      const previous = option.price;

      option.previousPrice = previous;
      option.price = price;
      option.lastUpdate = nowISO();
      option.stale = false;
      option.signal = optionSignal(price, previous);

      data.lastUpdate = option.lastUpdate;

      broadcast("options", {
        symbol,
        data
      });
    }
  }
}

// =====================================================
// TECHNICAL INDICATORS
// =====================================================

function calculateEMA(values, period) {
  if (!Array.isArray(values) || values.length < period) {
    return null;
  }

  let ema = values
    .slice(0, period)
    .reduce((sum, value) => sum + value, 0) / period;

  const multiplier = 2 / (period + 1);

  for (let i = period; i < values.length; i++) {
    ema =
      values[i] * multiplier +
      ema * (1 - multiplier);
  }

  return ema;
}

function calculateRSI(values, period = 14) {
  if (!Array.isArray(values) || values.length <= period) {
    return null;
  }

  let gains = 0;
  let losses = 0;

  for (let i = 1; i <= period; i++) {
    const change = values[i] - values[i - 1];

    gains += Math.max(change, 0);
    losses += Math.max(-change, 0);
  }

  let avgGain = gains / period;
  let avgLoss = losses / period;

  for (let i = period + 1; i < values.length; i++) {
    const change = values[i] - values[i - 1];

    avgGain =
      (avgGain * (period - 1) + Math.max(change, 0)) / period;

    avgLoss =
      (avgLoss * (period - 1) + Math.max(-change, 0)) / period;
  }

  if (avgLoss === 0) return 100;

  const rs = avgGain / avgLoss;

  return 100 - (100 / (1 + rs));
}

function getIndicators(symbol) {
  const values = marketData[symbol].history.map(x => x.price);

  const ema9 = calculateEMA(values, 9);
  const ema21 = calculateEMA(values, 21);
  const ema50 = calculateEMA(values, 50);
  const rsi = calculateRSI(values, 14);

  let signal = "WAIT";

  if (ema9 !== null && ema21 !== null && ema50 !== null && rsi !== null) {
    if (ema9 > ema21 && ema21 > ema50 && rsi >= 50 && rsi < 75) {
      signal = "BUY";
    } else if (
      ema9 < ema21 &&
      ema21 < ema50 &&
      rsi <= 50 &&
      rsi > 25
    ) {
      signal = "SELL";
    }
  }

  return {
    ema9,
    ema21,
    ema50,
    rsi,
    signal,
    source: "live-tick-history"
  };
}

// =====================================================
// HISTORICAL CANDLES
// =====================================================

const INTERVALS = [
  "ONE_MINUTE",
  "FIVE_MINUTE",
  "FIFTEEN_MINUTE",
  "ONE_HOUR"
];

function formatIST(date) {
  const parts = new Intl.DateTimeFormat("en-GB", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit"
  }).formatToParts(date);

  const obj = {};

  for (const part of parts) {
    obj[part.type] = part.value;
  }

  return `${obj.year}-${obj.month}-${obj.day} 09:15`;
}

app.get("/api/candles", async (req, res) => {
  try {
    const market = String(req.query.market || "NIFTY").toUpperCase();
    const interval = String(
      req.query.interval || "FIVE_MINUTE"
    ).toUpperCase();

    if (!MARKETS[market]) {
      return res.status(400).json({
        success: false,
        message: "Invalid market"
      });
    }

    if (!INTERVALS.includes(interval)) {
      return res.status(400).json({
        success: false,
        message: "Invalid interval"
      });
    }

    const loggedIn = await loginAngelOne();

    if (!loggedIn) {
      return res.status(503).json({
        success: false,
        message: "Angel One session unavailable"
      });
    }

    const now = new Date();
    const from = new Date(
      now.getTime() - 5 * 24 * 60 * 60 * 1000
    );

    const response = await smartApi.getCandleData({
      exchange: MARKETS[market].exchange,
      symboltoken: MARKETS[market].token,
      interval,
      fromdate: formatIST(from),
      todate: formatIST(now)
    });

    if (!response?.data || !Array.isArray(response.data)) {
      return res.status(502).json({
        success: false,
        message: "Historical data unavailable"
      });
    }

    const candles = response.data.filter(row =>
      row &&
      row.length >= 5 &&
      number(row[1]) > 0 &&
      number(row[2]) > 0 &&
      number(row[3]) > 0 &&
      number(row[4]) > 0
    );

    res.json({
      success: true,
      market,
      interval,
      count: candles.length,
      source: "Angel One historical API",
      candles
    });

  } catch (error) {
    console.error("[CANDLES]", sanitizeError(error));

    res.status(502).json({
      success: false,
      message: "Unable to fetch candles"
    });
  }
});

// =====================================================
// PAPER TRADING
// INDEX POINT SIMULATION ONLY
// =====================================================

function paperStatus() {
  return {
    enabled: paperTrading.enabled,
    emergencyStop: paperTrading.emergencyStop,
    balance: paperTrading.balance,
    initialBalance: paperTrading.initialBalance,
    totalProfit: paperTrading.totalProfit,
    totalTrades: paperTrading.totalTrades,
    winningTrades: paperTrading.winningTrades,
    losingTrades: paperTrading.losingTrades,
    position: paperTrading.position,
    settings: paperTrading.settings,
    updatedAt: paperTrading.updatedAt,
    mode: "INDEX_POINT_SIMULATION",
    realOrdersEnabled: false,
    persistence: "IN_MEMORY_ONLY"
  };
}

function validateMarket(symbol) {
  symbol = String(symbol || "").toUpperCase();

  if (!MARKETS[symbol]) {
    throw new Error("Invalid market");
  }

  if (!marketFresh(symbol)) {
    throw new Error("Market price stale or unavailable");
  }

  return symbol;
}

function calculatePnl(position, price) {
  const direction = position.side === "BUY" ? 1 : -1;

  return (
    (price - position.entry) *
    position.quantity *
    direction
  );
}

function closePaperAtPrice(reason, price) {
  const position = paperTrading.position;

  if (!position) return null;

  const pnl = calculatePnl(position, price);

  const trade = {
    ...position,
    exit: price,
    pnl,
    reason,
    closedAt: nowISO(),
    status: "CLOSED"
  };

  paperTrading.balance += pnl;
  paperTrading.totalProfit += pnl;
  paperTrading.totalTrades++;

  if (pnl >= 0) paperTrading.winningTrades++;
  else paperTrading.losingTrades++;

  paperTrading.trades.unshift(trade);
  paperTrading.trades = paperTrading.trades.slice(0, 100);

  paperTrading.position = null;
  paperTrading.updatedAt = nowISO();

  broadcast("paper", paperStatus());

  return trade;
}

function checkPaperPosition(symbol) {
  const position = paperTrading.position;

  if (!position || position.market !== symbol) return;

  const price = marketPrice(symbol);

  if (!price || !marketFresh(symbol)) return;

  position.currentPrice = price;
  position.unrealizedPnl = calculatePnl(position, price);

  const hitStop = position.side === "BUY"
    ? price <= position.stopLoss
    : price >= position.stopLoss;

  const hitTarget = position.side === "BUY"
    ? price >= position.target
    : price <= position.target;

  if (hitStop) {
    closePaperAtPrice("STOP_LOSS", price);
  } else if (hitTarget) {
    closePaperAtPrice("TARGET", price);
  }
}

function openPaperPosition(body) {
  if (!paperTrading.enabled) {
    throw new Error("Paper trading is stopped");
  }

  if (paperTrading.emergencyStop) {
    throw new Error("Emergency stop is active");
  }

  if (paperTrading.position) {
    throw new Error("Position already open");
  }

  const market = validateMarket(body.market);
  const side = String(body.side || "BUY").toUpperCase();

  if (!["BUY", "SELL"].includes(side)) {
    throw new Error("Side must be BUY or SELL");
  }

  const entry = marketPrice(market);

  const quantity = clamp(
    Math.floor(number(
      body.quantity,
      paperTrading.settings.quantity
    )),
    1,
    100
  );

  const riskPercent = clamp(
    paperTrading.settings.riskPercent,
    0.1,
    5
  );

  const riskPoints = entry * riskPercent / 100;
  const rewardPoints =
    riskPoints * paperTrading.settings.riskReward;

  const stopLoss = side === "BUY"
    ? entry - riskPoints
    : entry + riskPoints;

  const target = side === "BUY"
    ? entry + rewardPoints
    : entry - rewardPoints;

  const position = {
    id: crypto.randomUUID(),
    market,
    side,
    entry,
    currentPrice: entry,
    quantity,
    stopLoss,
    target,
    unrealizedPnl: 0,
    openedAt: nowISO(),
    mode: "INDEX_POINT_SIMULATION"
  };

  paperTrading.position = position;
  paperTrading.updatedAt = nowISO();

  broadcast("paper", paperStatus());

  return position;
}

// =====================================================
// PAPER API ROUTES
// =====================================================

app.get("/api/paper/status", (req, res) => {
  res.json({
    success: true,
    paperTrading: paperStatus()
  });
});

app.get("/api/paper/trades", (req, res) => {
  res.json({
    success: true,
    trades: paperTrading.trades
  });
});

app.post("/api/paper/start", (req, res) => {
  paperTrading.enabled = true;
  paperTrading.emergencyStop = false;
  paperTrading.updatedAt = nowISO();

  res.json({
    success: true,
    message: "Paper trading started",
    paperTrading: paperStatus()
  });
});

app.post("/api/paper/stop", (req, res) => {
  paperTrading.enabled = false;
  paperTrading.updatedAt = nowISO();

  res.json({
    success: true,
    message: "Paper trading stopped",
    paperTrading: paperStatus()
  });
});

app.post("/api/paper/open", (req, res) => {
  try {
    const position = openPaperPosition(req.body || {});

    res.json({
      success: true,
      message: "Paper position opened",
      position,
      paperTrading: paperStatus()
    });

  } catch (error) {
    res.status(400).json({
      success: false,
      message: sanitizeError(error)
    });
  }
});

app.post("/api/paper/close", (req, res) => {
  try {
    if (!paperTrading.position) {
      throw new Error("No open position");
    }

    const symbol = paperTrading.position.market;

    if (!marketFresh(symbol)) {
      throw new Error("Market price is stale");
    }

    const trade = closePaperAtPrice(
      "MANUAL",
      marketPrice(symbol)
    );

    res.json({
      success: true,
      message: "Paper position closed",
      trade,
      paperTrading: paperStatus()
    });

  } catch (error) {
    res.status(400).json({
      success: false,
      message: sanitizeError(error)
    });
  }
});

app.post("/api/paper/emergency-stop", (req, res) => {
  paperTrading.emergencyStop = true;
  paperTrading.enabled = false;
  paperTrading.updatedAt = nowISO();

  res.json({
    success: true,
    message: "Emergency stop activated",
    paperTrading: paperStatus()
  });
});

app.post("/api/paper/reset-emergency", (req, res) => {
  paperTrading.emergencyStop = false;
  paperTrading.updatedAt = nowISO();

  res.json({
    success: true,
    message: "Emergency stop reset",
    paperTrading: paperStatus()
  });
});

app.post("/api/paper/reset", (req, res) => {
  if (paperTrading.position) {
    return res.status(400).json({
      success: false,
      message: "Close open position first"
    });
  }

  paperTrading.enabled = false;
  paperTrading.emergencyStop = false;
  paperTrading.balance = paperTrading.initialBalance;
  paperTrading.totalProfit = 0;
  paperTrading.totalTrades = 0;
  paperTrading.winningTrades = 0;
  paperTrading.losingTrades = 0;
  paperTrading.trades = [];
  paperTrading.updatedAt = nowISO();

  res.json({
    success: true,
    message: "Paper trading reset",
    paperTrading: paperStatus()
  });
});

app.post("/api/paper/settings", (req, res) => {
  const body = req.body || {};

  const riskPercent = number(body.riskPercent);
  const riskReward = number(body.riskReward);
  const quantity = number(body.quantity);

  if (
    riskPercent < 0.1 || riskPercent > 5 ||
    riskReward < 1 || riskReward > 5 ||
    quantity < 1 || quantity > 100
  ) {
    return res.status(400).json({
      success: false,
      message: "Invalid paper settings"
    });
  }

  paperTrading.settings = {
    riskPercent,
    riskReward,
    quantity: Math.floor(quantity)
  };

  paperTrading.updatedAt = nowISO();

  res.json({
    success: true,
    settings: paperTrading.settings
  });
});

// =====================================================
// MARKET API
// =====================================================

app.get("/api/markets", (req, res) => {
  const result = {};

  for (const symbol of Object.keys(marketData)) {
    result[symbol] = {
      ...marketData[symbol],
      stale: !marketFresh(symbol)
    };
  }

  res.json({
    success: true,
    markets: result
  });
});

app.get("/api/options", (req, res) => {
  const result = {};

  for (const symbol of Object.keys(optionData)) {
    const item = optionData[symbol];

    result[symbol] = {
      ...item,
      CE: item.CE ? {
        ...item.CE,
        stale: !fresh(item.CE.lastUpdate, OPTION_STALE_MS)
      } : null,
      PE: item.PE ? {
        ...item.PE,
        stale: !fresh(item.PE.lastUpdate, OPTION_STALE_MS)
      } : null
    };
  }

  res.json({
    success: true,
    options: result
  });
});

// =====================================================
// STATUS API
// =====================================================

app.get("/api/status", (req, res) => {
  const markets = {};

  for (const symbol of Object.keys(marketData)) {
    markets[symbol] = {
      ...marketData[symbol],
      stale: !marketFresh(symbol),
      indicators: getIndicators(symbol)
    };
  }

  const options = {};

  for (const symbol of Object.keys(optionData)) {
    const item = optionData[symbol];

    options[symbol] = {
      ...item,
      CE: item.CE ? {
        ...item.CE,
        stale: !fresh(item.CE.lastUpdate, OPTION_STALE_MS)
      } : null,
      PE: item.PE ? {
        ...item.PE,
        stale: !fresh(item.PE.lastUpdate, OPTION_STALE_MS)
      } : null
    };
  }

  res.json({
    success: true,
    version: VERSION,
    timestamp: nowISO(),

    connection: {
      angelOneLoggedIn: !!sessionData,
      feedTokenAvailable: !!sessionData?.feedToken,
      websocketConnected: socketConnected,
      websocketConnecting: socketConnecting,
      reconnectAttempts
    },

    markets,
    options,
    paperTrading: paperStatus(),
    realOrdersEnabled: false
  });
});

app.get("/api/health", (req, res) => {
  res.json({
    success: true,
    status: "running",
    version: VERSION,
    timestamp: nowISO(),
    realOrdersEnabled: false
  });
});

// =====================================================
// MANUAL RECONNECT
// =====================================================

app.post("/api/reconnect", async (req, res) => {
  try {
    closeMarketSocket();

    sessionData = null;
    smartApi = null;

    const loggedIn = await loginAngelOne();

    if (!loggedIn) {
      return res.status(503).json({
        success: false,
        message: "Angel One login failed"
      });
    }

    const connected = await connectMarketSocket();

    res.json({
      success: connected,
      message: connected
        ? "WebSocket connected"
        : "WebSocket connection failed",
      connection: {
        websocketConnected: socketConnected,
        websocketConnecting: socketConnecting
      }
    });

  } catch (error) {
    res.status(500).json({
      success: false,
      message: sanitizeError(error)
    });
  }
});

// =====================================================
// PERMANENT REAL ORDER BLOCKER
// =====================================================

app.all("/api/order", (req, res) => {
  return res.status(403).json({
    success: false,
    error: "REAL_TRADING_DISABLED",
    message: "Real order placement is disabled.",
    realOrdersEnabled: false
  });
});

app.all("/api/order/*", (req, res) => {
  return res.status(403).json({
    success: false,
    error: "REAL_TRADING_DISABLED",
    message: "Real order placement is disabled.",
    realOrdersEnabled: false
  });
});

// =====================================================
// UNKNOWN API ROUTES
// =====================================================

app.use("/api", (req, res) => {
  res.status(404).json({
    success: false,
    message: "API endpoint not found"
  });
});

// =====================================================
// BACKGROUND TASKS
// =====================================================

setInterval(() => {
  for (const symbol of Object.keys(marketData)) {
    marketData[symbol].stale = !marketFresh(symbol);
  }
}, 3000);

setInterval(() => {
  if (socketConnected) {
    refreshOptionContracts(false)
      .then(() => subscribeOptionTokens())
      .catch(error => {
        console.error("[OPTIONS TIMER]", sanitizeError(error));
      });
  }
}, 60000);

// =====================================================
// SERVER START
// =====================================================

const server = app.listen(PORT, async () => {
  console.log("======================================");
  console.log(" AARADHYA TRADING BOT " + VERSION);
  console.log(" Port:", PORT);
  console.log(" Mode: PAPER TRADING ONLY");
  console.log(" Real orders enabled:", REAL_ORDERS_ENABLED);
  console.log("======================================");

  const loggedIn = await loginAngelOne();

  if (loggedIn) {
    console.log("[STARTUP] Angel One login ready");

    await downloadOptionMaster();
    await connectMarketSocket();

  } else {
    console.log("[STARTUP] Waiting for valid credentials");
  }
});

server.on("error", error => {
  console.error("[SERVER ERROR]", sanitizeError(error));
});

process.on("unhandledRejection", error => {
  console.error("[UNHANDLED REJECTION]", sanitizeError(error));
});

process.on("uncaughtException", error => {
  console.error("[UNCAUGHT EXCEPTION]", sanitizeError(error));
});

process.on("SIGTERM", () => {
  console.log("[SERVER] SIGTERM received");

  closeMarketSocket();

  server.close(() => {
    process.exit(0);
  });
});
