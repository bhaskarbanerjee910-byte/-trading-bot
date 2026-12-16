
require("dotenv").config();

const express = require("express");
const path = require("path");
const crypto = require("crypto");
const https = require("https");
const { SmartAPI, WebSocketV2 } = require("smartapi-javascript");
const { authenticator } = require("otplib");

const app = express();
const PORT = Number(process.env.PORT) || 3000;

// ======================================================
// AARADHYA TRADING BOT V14
// REAL TRADING IS PERMANENTLY DISABLED
// ======================================================

const BOT_VERSION = "V14";
const REAL_ORDERS_ENABLED = false;

if (REAL_ORDERS_ENABLED !== false) {
  throw new Error("SECURITY ERROR: Real orders must remain disabled.");
}

app.use(express.json({ limit: "100kb" }));
app.use(express.static(path.join(__dirname, "public")));

app.disable("x-powered-by");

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
    name: "NIFTY",
    token: "99926000",
    exchangeType: 1,
    exchange: "NSE",
    symbol: "NIFTY",
    lotSize: 1
  },
  BANKNIFTY: {
    name: "BANKNIFTY",
    token: "99926009",
    exchangeType: 1,
    exchange: "NSE",
    symbol: "BANKNIFTY",
    lotSize: 1
  },
  SENSEX: {
    name: "SENSEX",
    token: "99919000",
    exchangeType: 3,
    exchange: "BSE",
    symbol: "SENSEX",
    lotSize: 1
  }
};

const MARKET_STALE_MS = 15000;
const OPTION_STALE_MS = 20000;
const PAPER_STALE_MS = 10000;
const RECONNECT_DELAY_MS = 5000;

let smartApi = null;
let loginPromise = null;
let sessionData = null;

let marketSocket = null;
let socketConnected = false;
let socketConnecting = false;
let intentionalSocketClose = false;
let reconnectTimer = null;
let reconnectAttempts = 0;

let optionMaster = [];
let optionContracts = {};
let optionRefreshPromise = null;
let lastOptionRefresh = 0;

const marketData = {};

for (const key of Object.keys(MARKETS)) {
  marketData[key] = {
    symbol: key,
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

const optionData = {
  NIFTY: {
    expiry: null,
    strike: null,
    CE: null,
    PE: null,
    lastUpdate: null
  },
  BANKNIFTY: {
    expiry: null,
    strike: null,
    CE: null,
    PE: null,
    lastUpdate: null
  },
  SENSEX: {
    expiry: null,
    strike: null,
    CE: null,
    PE: null,
    lastUpdate: null
  }
};

const clients = new Set();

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

// ======================================================
// BASIC HELPERS
// ======================================================

function nowISO() {
  return new Date().toISOString();
}

function safeNumber(value, fallback = 0) {
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

function isFresh(timestamp, maxAge) {
  if (!timestamp) return false;
  return Date.now() - new Date(timestamp).getTime() <= maxAge;
}

function normalizePrice(value) {
  const n = safeNumber(value);
  if (!n || n < 0) return 0;

  // SmartAPI index LTP is generally provided in rupees.
  // Do not apply speculative scaling to unknown fields.
  return n;
}

function getMarketPrice(symbol) {
  const item = marketData[symbol];
  if (!item) return 0;
  return safeNumber(item.price);
}

function getMarketFreshness(symbol) {
  const item = marketData[symbol];
  if (!item || !item.lastUpdate) return false;
  return isFresh(item.lastUpdate, MARKET_STALE_MS);
}

function updateMarketPrice(symbol, price, tick = {}) {
  const item = marketData[symbol];
  if (!item || !Number.isFinite(price) || price <= 0) return;

  const previous = item.price;

  item.price = price;
  item.lastUpdate = nowISO();
  item.source = "angel-one-websocket";
  item.stale = false;

  if (tick.open_price !== undefined) {
    item.open = normalizePrice(tick.open_price);
  }

  if (tick.high_price !== undefined) {
    item.high = normalizePrice(tick.high_price);
  }

  if (tick.low_price !== undefined) {
    item.low = normalizePrice(tick.low_price);
  }

  if (tick.volume_trade_for_the_day !== undefined) {
    item.volume = safeNumber(tick.volume_trade_for_the_day);
  }

  if (item.previousClose > 0) {
    item.change = price - item.previousClose;
    item.changePercent =
      (item.change / item.previousClose) * 100;
  }

  if (previous !== price) {
    item.history.push({
      time: Date.now(),
      price
    });

    if (item.history.length > 1500) {
      item.history.splice(0, item.history.length - 1500);
    }
  }

  checkPaperPosition(symbol);
  broadcastEvent("market", {
    symbol,
    data: item
  });
}

function sanitizeError(error) {
  return String(error?.message || error || "Unknown error")
    .replace(/[\r\n]/g, " ")
    .slice(0, 250);
}

// ======================================================
// SSE LIVE STREAM
// ======================================================

function broadcastEvent(event, data) {
  const message =
    `event: ${event}\n` +
    `data: ${JSON.stringify(data)}\n\n`;

  for (const client of clients) {
    try {
      if (client.writable && !client.destroyed) {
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
    version: BOT_VERSION,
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

// ======================================================
// ANGEL ONE LOGIN
// ======================================================

async function loginAngelOne() {
  if (sessionData?.jwtToken && smartApi) {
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
        console.log("[ANGEL] Credentials missing.");
        return false;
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

      const data = response?.data;

      if (!data?.jwtToken || !data?.feedToken) {
        console.error("[ANGEL] Login failed: invalid session response.");
        sessionData = null;
        return false;
      }

      sessionData = {
        jwtToken: data.jwtToken,
        refreshToken: data.refreshToken,
        feedToken: data.feedToken
      };

      console.log("[ANGEL] Login successful.");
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

// ======================================================
// OPTION MASTER DOWNLOAD
// ======================================================

function downloadJSON(url) {
  return new Promise((resolve, reject) => {
    https.get(url, response => {
      if (response.statusCode !== 200) {
        response.resume();
        return reject(
          new Error("Instrument master HTTP " + response.statusCode)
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
          reject(new Error("Invalid instrument master JSON"));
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
      throw new Error("Invalid instrument master format");
    }

    optionMaster = rows;
    console.log("[OPTIONS] Instrument master loaded:", rows.length);

    return true;
  } catch (error) {
    console.error("[OPTIONS MASTER]", sanitizeError(error));
    return false;
  }
}

function getISTDateKey(date = new Date()) {
  return new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit"
  }).format(date);
}

function parseExpiry(value) {
  if (!value) return null;

  const text = String(value).trim();

  const formats = [
    /^(\d{2})([A-Z]{3})(\d{4})$/,
    /^(\d{2})-(\d{2})-(\d{4})$/
  ];

  const monthMap = {
    JAN: "01", FEB: "02", MAR: "03",
    APR: "04", MAY: "05", JUN: "06",
    JUL: "07", AUG: "08", SEP: "09",
    OCT: "10", NOV: "11", DEC: "12"
  };

  let match = text.match(formats[0]);

  if (match) {
    const month = monthMap[match[2]];
    if (!month) return null;
    return `${match[3]}-${month}-${match[1]}`;
  }

  match = text.match(formats[1]);

  if (match) {
    return `${match[3]}-${match[2]}-${match[1]}`;
  }

  const parsed = new Date(text);
  if (Number.isNaN(parsed.getTime())) return null;

  return getISTDateKey(parsed);
}

function getAvailableExpiries(symbol) {
  const exchange = symbol === "SENSEX" ? "BFO" : "NFO";
  const today = getISTDateKey();

  const expiries = new Set();

  for (const row of optionMaster) {
    if (
      row.exch_seg !== exchange ||
      row.instrumenttype !== "OPTIDX"
    ) continue;

    const expiry = parseExpiry(row.expiry);
    if (expiry && expiry >= today) {
      expiries.add(expiry);
    }
  }

  return [...expiries].sort();
}

function getOptionStrikeValue(row) {
  const raw = safeNumber(row.strike);
  if (!raw) return 0;

  // Angel One instrument master commonly stores strike * 100.
  return raw / 100;
}

function findATMContracts(symbol, expiry, spot) {
  const exchange = symbol === "SENSEX" ? "BFO" : "NFO";
  const step = symbol === "BANKNIFTY" ? 100 :
    symbol === "SENSEX" ? 100 : 50;

  const atm = Math.round(spot / step) * step;

  const matches = optionMaster.filter(row => {
    return (
      row.exch_seg === exchange &&
      row.instrumenttype === "OPTIDX" &&
      parseExpiry(row.expiry) === expiry &&
      String(row.name).toUpperCase() === symbol &&
      Math.abs(getOptionStrikeValue(row) - atm) < 0.01
    );
  });

  const ce = matches.find(row => row.symbol.endsWith("CE"));
  const pe = matches.find(row => row.symbol.endsWith("PE"));

  return {
    strike: atm,
    CE: ce || null,
    PE: pe || null
  };
}

async function refreshOptionContracts(force = false) {
  if (optionRefreshPromise) {
    return optionRefreshPromise;
  }

  if (
    !force &&
    Date.now() - lastOptionRefresh < 60000
  ) {
    return true;
  }

  optionRefreshPromise = (async () => {
    try {
      if (!optionMaster.length) {
        const loaded = await downloadOptionMaster();
        if (!loaded) return false;
      }

      for (const symbol of Object.keys(MARKETS)) {
        const spot = getMarketPrice(symbol);
        if (!spot) continue;

        const expiries = getAvailableExpiries(symbol);
        if (!expiries.length) continue;

        const expiry = expiries[0];
        const contracts = findATMContracts(symbol, expiry, spot);

        if (!contracts.CE || !contracts.PE) {
          console.log(`[OPTIONS] ATM contracts unavailable: ${symbol}`);
          continue;
        }

        const previous = optionContracts[symbol];

        const changed =
          previous?.CE?.symbol !== contracts.CE.symbol ||
          previous?.PE?.symbol !== contracts.PE.symbol;

        optionContracts[symbol] = {
          expiry,
          strike: contracts.strike,
          CE: contracts.CE,
          PE: contracts.PE
        };

        if (changed) {
          optionData[symbol] = {
            expiry,
            strike: contracts.strike,
            CE: {
              symbol: contracts.CE.symbol,
              token: contracts.CE.token,
              price: 0,
              lastUpdate: null,
              signal: "WAIT",
              stale: true
            },
            PE: {
              symbol: contracts.PE.symbol,
              token: contracts.PE.token,
              price: 0,
              lastUpdate: null,
              signal: "WAIT",
              stale: true
            },
            lastUpdate: null
          };
        }
      }

      lastOptionRefresh = Date.now();
      subscribeOptionTokens();

      broadcastEvent("options", optionData);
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

// ======================================================
// OPTION PRICE AND SIGNAL
// ======================================================

function getOptionSignal(current, previous) {
  if (!current || current <= 0 || !previous || previous <= 0) {
    return "WAIT";
  }

  const change = ((current - previous) / previous) * 100;

  if (change >= 0.5) return "BUY";
  if (change <= -0.5) return "SELL";

  return "WAIT";
}

function updateOptionPrice(token, price) {
  if (!price || price <= 0) return;

  for (const symbol of Object.keys(optionContracts)) {
    const contracts = optionContracts[symbol];
    const data = optionData[symbol];

    for (const side of ["CE", "PE"]) {
      const contract = contracts?.[side];
      const option = data?.[side];

      if (!contract || !option || String(contract.token) !== String(token)) {
        continue;
      }

      const previous = option.price;

      option.previousPrice = previous;
      option.price = price;
      option.lastUpdate = nowISO();
      option.stale = false;
      option.signal = getOptionSignal(price, previous);

      data.lastUpdate = option.lastUpdate;

      broadcastEvent("options", {
        symbol,
        data
      });
    }
  }
}

function subscribeOptionTokens() {
  if (!marketSocket || !socketConnected) return;

  const tokens = [];

  for (const symbol of Object.keys(optionContracts)) {
    const item = optionContracts[symbol];

    for (const side of ["CE", "PE"]) {
      if (item?.[side]?.token) {
        tokens.push({
          exchangeType: symbol === "SENSEX" ? 4 : 2,
          tokens: [String(item[side].token)]
        });
      }
    }
  }

  if (!tokens.length) return;

  try {
    marketSocket.subscribe(
      "AARADHYA_OPTIONS",
      1,
      tokens
    );
  } catch (error) {
    console.error("[OPTIONS SUBSCRIBE]", sanitizeError(error));
  }
}

// ======================================================
// WEBSOCKET CONNECTION
// ======================================================

function scheduleReconnect() {
  if (intentionalSocketClose || reconnectTimer) return;

  reconnectAttempts++;

  const delay = Math.min(
    RECONNECT_DELAY_MS * Math.min(reconnectAttempts, 6),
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
  if (socketConnected || socketConnecting) return socketConnected;

  const loggedIn = await loginAngelOne();
  if (!loggedIn || !sessionData) return false;

  socketConnecting = true;
  intentionalSocketClose = false;

  return new Promise(resolve => {
    let settled = false;

    const finish = value => {
      if (settled) return;
      settled = true;
      resolve(value);
    };

    try {
      const socket = new WebSocketV2({
        jwttoken: sessionData.jwtToken,
        apikey: CONFIG.apiKey,
        clientcode: CONFIG.clientCode,
        feedtoken: sessionData.feedToken
      });

      marketSocket = socket;

      socket.on("connect", () => {
        if (marketSocket !== socket) return;

        socketConnected = true;
        socketConnecting = false;
        reconnectAttempts = 0;

        console.log("[WS] Connected.");

        const tokenList = Object.values(MARKETS).map(item => ({
          exchangeType: item.exchangeType,
          tokens: [item.token]
        }));

        try {
          socket.subscribe(
            "AARADHYA_MARKETS",
            1,
            tokenList
          );
        } catch (error) {
          console.error("[WS SUBSCRIBE]", sanitizeError(error));
        }

        finish(true);
        refreshOptionContracts(true);
      });

      socket.on("tick", message => {
        if (marketSocket !== socket) return;
        handleMarketTick(message);
      });

      socket.on("error", error => {
        console.error("[WS ERROR]", sanitizeError(error));

        if (marketSocket !== socket) return;

        socketConnected = false;
        socketConnecting = false;
        finish(false);
      });

      socket.on("close", () => {
        if (marketSocket !== socket) return;

        marketSocket = null;
        socketConnected = false;
        socketConnecting = false;

        console.log("[WS] Disconnected.");

        finish(false);

        if (!intentionalSocketClose) {
          scheduleReconnect();
        }
      });

      Promise.resolve(socket.connect()).catch(error => {
        console.error("[WS CONNECT]", sanitizeError(error));

        if (marketSocket === socket) {
          socketConnected = false;
          socketConnecting = false;
          marketSocket = null;
        }

        finish(false);
        scheduleReconnect();
      });

      setTimeout(() => {
        if (!settled) {
          console.log("[WS] Connection confirmation timeout.");
          socketConnecting = false;
          finish(false);
        }
      }, 15000);

    } catch (error) {
      socketConnecting = false;
      console.error("[WS INIT]", sanitizeError(error));
      finish(false);
      scheduleReconnect();
    }
  });
}

function handleMarketTick(message) {
  let tick = message;

  if (typeof message === "string") {
    try {
      tick = JSON.parse(message);
    } catch {
      return;
    }
  }

  if (Array.isArray(tick)) {
    for (const item of tick) handleMarketTick(item);
    return;
  }

  if (!tick || typeof tick !== "object") return;

  const token = String(
    tick.token ||
    tick.symbolToken ||
    tick.instrument_token ||
    ""
  );

  const rawPrice =
    tick.last_traded_price ??
    tick.ltp ??
    tick.lastTradedPrice;

  if (rawPrice === undefined) return;

  let price = safeNumber(rawPrice);

  // SmartAPI WebSocket LTP commonly uses paise-scaled integers.
  // Apply conversion only to integer-like values above a conservative threshold.
  if (Number.isInteger(price) && price > 100000) {
    price = price / 100;
  }

  if (!price || price <= 0) return;

  for (const [symbol, market] of Object.entries(MARKETS)) {
    if (token === market.token) {
      updateMarketPrice(symbol, price, tick);
      return;
    }
  }

  updateOptionPrice(token, price);
}

// ======================================================
// TECHNICAL INDICATORS
// ======================================================

function calculateEMA(values, period) {
  if (!Array.isArray(values) || values.length < period) {
    return null;
  }

  const multiplier = 2 / (period + 1);

  let ema = values
    .slice(0, period)
    .reduce((sum, value) => sum + value, 0) / period;

  for (let i = period; i < values.length; i++) {
    ema = values[i] * multiplier + ema * (1 - multiplier);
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

    if (change > 0) gains += change;
    else losses += Math.abs(change);
  }

  let avgGain = gains / period;
  let avgLoss = losses / period;

  for (let i = period + 1; i < values.length; i++) {
    const change = values[i] - values[i - 1];

    const gain = Math.max(change, 0);
    const loss = Math.max(-change, 0);

    avgGain = ((avgGain * (period - 1)) + gain) / period;
    avgLoss = ((avgLoss * (period - 1)) + loss) / period;
  }

  if (avgLoss === 0) return 100;

  const rs = avgGain / avgLoss;
  return 100 - (100 / (1 + rs));
}

function calculateIndicators(values) {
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
    signal
  };
}

// ======================================================
// HISTORICAL CANDLES
// ======================================================

const INTERVALS = {
  ONE_MINUTE: "ONE_MINUTE",
  FIVE_MINUTE: "FIVE_MINUTE",
  FIFTEEN_MINUTE: "FIFTEEN_MINUTE",
  ONE_HOUR: "ONE_HOUR"
};

function getCandleDuration(interval) {
  const map = {
    ONE_MINUTE: 1,
    FIVE_MINUTE: 5,
    FIFTEEN_MINUTE: 15,
    ONE_HOUR: 60
  };

  return map[interval] || 5;
}

function getDateRange(interval) {
  const now = new Date();
  const from = new Date(now.getTime() - 5 * 24 * 60 * 60 * 1000);

  const format = date => {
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
  };

  return {
    fromdate: format(from),
    todate: format(now),
    interval
  };
}

app.get("/api/candles", async (req, res) => {
  try {
    const market = String(req.query.market || "NIFTY").toUpperCase();
    const interval = String(req.query.interval || "FIVE_MINUTE").toUpperCase();

    if (!MARKETS[market]) {
      return res.status(400).json({
        success: false,
        message: "Invalid market"
      });
    }

    if (!INTERVALS[interval]) {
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

    const params = {
      exchange: MARKETS[market].exchange,
      symboltoken: MARKETS[market].token,
      interval,
      ...getDateRange(interval)
    };

    const response = await smartApi.getCandleData(params);

    if (!response?.data || !Array.isArray(response.data)) {
      return res.status(502).json({
        success: false,
        message: "Historical candle data unavailable"
      });
    }

    const candles = response.data.map(row => ({
      time: row[0],
      open: safeNumber(row[1]),
      high: safeNumber(row[2]),
      low: safeNumber(row[3]),
      close: safeNumber(row[4]),
      volume: safeNumber(row[5])
    })).filter(row =>
      row.time &&
      row.open > 0 &&
      row.high > 0 &&
      row.low > 0 &&
      row.close > 0
    );

    res.json({
      success: true,
      market,
      interval,
      count: candles.length,
      source: "Angel One historical API",
      candles: candles.map(c => [
        c.time,
        c.open,
        c.high,
        c.low,
        c.close,
        c.volume
      ])
    });

  } catch (error) {
    console.error("[CANDLES]", sanitizeError(error));

    res.status(502).json({
      success: false,
      message: "Unable to fetch historical candles"
    });
  }
});

// ======================================================
// PAPER TRADING ENGINE
// INDEX-POINT SIMULATION ONLY
// ======================================================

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

function validatePaperMarket(market) {
  const symbol = String(market || "").toUpperCase();

  if (!MARKETS[symbol]) {
    throw new Error("Invalid market");
  }

  if (!getMarketFreshness(symbol)) {
    throw new Error("Market price is stale or unavailable");
  }

  return symbol;
}

function openPaperPosition(input) {
  if (!paperTrading.enabled) {
    throw new Error("Paper trading is stopped");
  }

  if (paperTrading.emergencyStop) {
    throw new Error("Emergency stop is active");
  }

  if (paperTrading.position) {
    throw new Error("A paper position is already open");
  }

  const market = validatePaperMarket(input.market);
  const side = String(input.side || "BUY").toUpperCase();

  if (!["BUY", "SELL"].includes(side)) {
    throw new Error("Side must be BUY or SELL");
  }

  const entry = getMarketPrice(market);
  const quantity = clamp(
    Math.floor(safeNumber(input.quantity, paperTrading.settings.quantity)),
    1,
    100
  );

  const riskPercent = clamp(
    safeNumber(paperTrading.settings.riskPercent, 1),
    0.1,
    5
  );

  const riskPoints = entry * (riskPercent / 100);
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

  return position;
}

function calculatePositionPnl(position, price) {
  const direction = position.side === "BUY" ? 1 : -1;
  return (price - position.entry) * position.quantity * direction;
}

function closePaperPosition(reason = "MANUAL") {
  const position = paperTrading.position;

  if (!position) {
    throw new Error("No open paper position");
  }

  if (!getMarketFreshness(position.market)) {
    throw new Error("Cannot close using stale market price");
  }

  const exit = getMarketPrice(position.market);
  const pnl = calculatePositionPnl(position, exit);

  const trade = {
    ...position,
    exit,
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

  broadcastEvent("paper", paperStatus());

  return trade;
}

function checkPaperPosition(symbol) {
  const position = paperTrading.position;

  if (!position || position.market !== symbol) return;

  const price = getMarketPrice(symbol);
  if (!price || !getMarketFreshness(symbol)) return;

  position.currentPrice = price;
  position.unrealizedPnl = calculatePositionPnl(position, price);

  const hitStop = position.side === "BUY"
    ? price <= position.stopLoss
    : price >= position.stopLoss;

  const hitTarget = position.side === "BUY"
    ? price >= position.target
    : price <= position.target;

  if (hitStop || hitTarget) {
    try {
      // Internal paper simulation close only.
      const reason = hitStop ? "STOP_LOSS" : "TARGET";
      const pnl = calculatePositionPnl(position, price);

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

      broadcastEvent("paper", paperStatus());
    } catch (error) {
      console.error("[PAPER EXIT]", sanitizeError(error));
    }
  }
}

// ======================================================
// PAPER TRADING ROUTES
// ======================================================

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
    const trade = closePaperPosition("MANUAL");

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
    message: "Paper trading emergency stop activated",
    paperTrading: paperStatus()
  });
});

app.post("/api/paper/reset-emergency", (req, res) => {
  paperTrading.emergencyStop = false;
  paperTrading.updatedAt = nowISO();

  res.json({
    success: true,
    message: "Paper emergency stop reset",
    paperTrading: paperStatus()
  });
});

app.post("/api/paper/reset", (req, res) => {
  if (paperTrading.position) {
    return res.status(400).json({
      success: false,
      message: "Close the open position before resetting"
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
    message: "Paper trading statistics reset",
    paperTrading: paperStatus()
  });
});

app.post("/api/paper/settings", (req, res) => {
  const body = req.body || {};

  const riskPercent = safeNumber(body.riskPercent);
  const riskReward = safeNumber(body.riskReward);
  const quantity = safeNumber(body.quantity);

  if (
    riskPercent < 0.1 || riskPercent > 5 ||
    riskReward < 1 || riskReward > 5 ||
    quantity < 1 || quantity > 100
  ) {
    return res.status(400).json({
      success: false,
      message: "Settings out of allowed range"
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

// ======================================================
// MARKET AND OPTION API
// ======================================================

app.get("/api/markets", (req, res) => {
  res.json({
    success: true,
    markets: marketData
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
        stale: !isFresh(item.CE.lastUpdate, OPTION_STALE_MS)
      } : null,
      PE: item.PE ? {
        ...item.PE,
        stale: !isFresh(item.PE.lastUpdate, OPTION_STALE_MS)
      } : null
    };
  }

  res.json({
    success: true,
    options: result
  });
});

// ======================================================
// STATUS AND HEALTH
// ======================================================

app.get("/api/health", (req, res) => {
  res.json({
    success: true,
    status: "running",
    version: BOT_VERSION,
    timestamp: nowISO(),
    realOrdersEnabled: false
  });
});

app.get("/api/status", (req, res) => {
  for (const symbol of Object.keys(marketData)) {
    marketData[symbol].stale =
      !isFresh(marketData[symbol].lastUpdate, MARKET_STALE_MS);
  }

  const markets = {};

  for (const symbol of Object.keys(marketData)) {
    markets[symbol] = {
      ...marketData[symbol],
      indicators: calculateIndicators(
        marketData[symbol].history.map(x => x.price)
      )
    };
  }

  const options = {};

  for (const symbol of Object.keys(optionData)) {
    const item = optionData[symbol];

    options[symbol] = {
      ...item,
      CE: item.CE ? {
        ...item.CE,
        stale: !isFresh(item.CE.lastUpdate, OPTION_STALE_MS)
      } : null,
      PE: item.PE ? {
        ...item.PE,
        stale: !isFresh(item.PE.lastUpdate, OPTION_STALE_MS)
      } : null
    };
  }

  res.json({
    success: true,
    version: BOT_VERSION,
    timestamp: nowISO(),
    connection: {
      angelOneLoggedIn: !!sessionData,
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

// ======================================================
// RECONNECT
// ======================================================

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
        ? "Market socket connected"
        : "Market socket connection pending or failed",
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

// ======================================================
// REAL ORDER BLOCKER
// NEVER ENABLE THIS ROUTE
// ======================================================

app.all("/api/order", (req, res) => {
  return res.status(403).json({
    success: false,
    error: "REAL_TRADING_DISABLED",
    message: "Real order placement is permanently disabled in this bot.",
    realOrdersEnabled: false
  });
});

app.all("/api/order/*", (req, res) => {
  return res.status(403).json({
    success: false,
    error: "REAL_TRADING_DISABLED",
    message: "Real order placement is permanently disabled in this bot.",
    realOrdersEnabled: false
  });
});

// ======================================================
// UNKNOWN API ROUTES
// ======================================================

app.use("/api", (req, res) => {
  res.status(404).json({
    success: false,
    message: "API endpoint not found"
  });
});

// ======================================================
// BACKGROUND TASKS
// ======================================================

setInterval(() => {
  for (const symbol of Object.keys(marketData)) {
    const item = marketData[symbol];
    item.stale = !isFresh(item.lastUpdate, MARKET_STALE_MS);
  }
}, 3000);

setInterval(() => {
  if (socketConnected) {
    refreshOptionContracts(false);
  }
}, 60000);

// ======================================================
// SERVER START
// ======================================================

const server = app.listen(PORT, async () => {
  console.log("========================================");
  console.log(" AARADHYA TRADING BOT " + BOT_VERSION);
  console.log(" Port:", PORT);
  console.log(" Real orders:", REAL_ORDERS_ENABLED);
  console.log(" Mode: PAPER TRADING ONLY");
  console.log("========================================");

  const loggedIn = await loginAngelOne();

  if (loggedIn) {
    await connectMarketSocket();
    await downloadOptionMaster();
    await refreshOptionContracts(true);
  } else {
    console.log("[STARTUP] Waiting for valid Angel One credentials.");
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
  console.log("[SERVER] SIGTERM received.");

  closeMarketSocket();

  server.close(() => {
    process.exit(0);
  });
});
