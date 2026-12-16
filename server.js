
"use strict";

require("dotenv").config();

const express = require("express");
const path = require("path");
const https = require("https");
const { SmartAPI, WebSocketV2 } = require("smartapi-javascript");
const { authenticator } = require("otplib");

const app = express();

app.use(express.json({ limit: "100kb" }));
app.use(express.static(path.join(__dirname, "public")));

const PORT = Number(process.env.PORT) || 3000;

// =====================================================
// SECURITY: PAPER TRADING ONLY
// =====================================================

const REAL_ORDERS_ENABLED = false;

app.use((req, res, next) => {
  if (
    req.path === "/api/order" ||
    req.path.startsWith("/api/order/")
  ) {
    return res.status(403).json({
      success: false,
      error: "REAL ORDER PLACEMENT IS PERMANENTLY DISABLED",
      mode: "PAPER_ONLY"
    });
  }
  next();
});

// =====================================================
// CONFIGURATION
// =====================================================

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
    name: "NIFTY",
    token: "99926000",
    exchangeType: 1
  },
  BANKNIFTY: {
    name: "BANKNIFTY",
    token: "99926009",
    exchangeType: 1
  },
  SENSEX: {
    name: "SENSEX",
    token: "99919000",
    exchangeType: 3
  }
};

const MARKET_MASTER_URL =
  "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json";

// =====================================================
// GLOBAL STATE
// =====================================================

let smartApi = null;
let sessionData = null;
let marketSocket = null;

let socketConnecting = false;
let socketConnected = false;
let reconnectTimer = null;
let reconnectDelay = 5000;
let socketGeneration = 0;

let instrumentMaster = [];
let optionContracts = {
  NIFTY: null,
  BANKNIFTY: null,
  SENSEX: null
};

let subscribedOptionSignature = "";

const marketData = {
  NIFTY: {
    symbol: "NIFTY",
    price: 0,
    previousPrice: 0,
    change: 0,
    changePercent: 0,
    token: "99926000",
    updatedAt: null
  },
  BANKNIFTY: {
    symbol: "BANKNIFTY",
    price: 0,
    previousPrice: 0,
    change: 0,
    changePercent: 0,
    token: "99926009",
    updatedAt: null
  },
  SENSEX: {
    symbol: "SENSEX",
    price: 0,
    previousPrice: 0,
    change: 0,
    changePercent: 0,
    token: "99919000",
    updatedAt: null
  }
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

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function safeNumber(value, fallback = 0) {
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

function istDateTime(date = new Date()) {
  const d = new Date(
    date.toLocaleString("en-US", {
      timeZone: "Asia/Kolkata"
    })
  );

  const pad = n => String(n).padStart(2, "0");

  return (
    d.getFullYear() + "-" +
    pad(d.getMonth() + 1) + "-" +
    pad(d.getDate()) + " " +
    pad(d.getHours()) + ":" +
    pad(d.getMinutes())
  );
}

function marketOpen() {
  const now = new Date();

  const ist = new Date(
    now.toLocaleString("en-US", {
      timeZone: "Asia/Kolkata"
    })
  );

  const day = ist.getDay();
  const minutes = ist.getHours() * 60 + ist.getMinutes();

  return (
    day >= 1 &&
    day <= 5 &&
    minutes >= 555 &&
    minutes <= 930
  );
}

function sendSSE(event, data) {
  const message =
    `event: ${event}\n` +
    `data: ${JSON.stringify(data)}\n\n`;

  for (const client of sseClients) {
    try {
      client.write(message);
    } catch (error) {
      sseClients.delete(client);
    }
  }
}

function getMarketSnapshot() {
  return {
    ...marketData,
    connected: socketConnected,
    marketOpen: marketOpen(),
    updatedAt: new Date().toISOString()
  };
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
    throw new Error("Angel One credentials missing in Render Environment");
  }

  smartApi = new SmartAPI({
    api_key: CONFIG.apiKey
  });

  const otp = authenticator.generate(CONFIG.totpSecret);

  log("[ANGEL] Starting login...");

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
      response?.message || "Angel One login failed"
    );
  }

  const jwtToken = response.data.jwtToken;
  const feedToken = response.data.feedToken;
  const refreshToken = response.data.refreshToken;

  if (!jwtToken || !feedToken) {
    throw new Error(
      "Login response did not contain JWT Token or Feed Token"
    );
  }

  sessionData = {
    jwtToken,
    feedToken,
    refreshToken
  };

  log("[ANGEL] Login successful");
  log("[ANGEL] JWT received:", Boolean(jwtToken));
  log("[ANGEL] Feed token received:", Boolean(feedToken));

  return sessionData;
}

// =====================================================
// INSTRUMENT MASTER
// =====================================================

function downloadJSON(url) {
  return new Promise((resolve, reject) => {
    https.get(
      url,
      {
        headers: {
          "User-Agent": "Mozilla/5.0"
        }
      },
      response => {
        if (response.statusCode !== 200) {
          response.resume();
          return reject(
            new Error("Instrument master download failed: " +
              response.statusCode)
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
    ).on("error", reject);
  });
}

async function loadInstrumentMaster() {
  try {
    log("[OPTIONS] Downloading instrument master...");

    const data = await downloadJSON(MARKET_MASTER_URL);

    if (!Array.isArray(data)) {
      throw new Error("Invalid instrument master format");
    }

    instrumentMaster = data;

    log(
      "[OPTIONS] Instrument master loaded:",
      instrumentMaster.length
    );

    return true;
  } catch (error) {
    log("[OPTIONS MASTER ERROR]", error.message);
    return false;
  }
}

// =====================================================
// OPTION CONTRACT SELECTION
// =====================================================

function getUnderlyingName(symbol) {
  if (symbol === "BANKNIFTY") return "BANKNIFTY";
  if (symbol === "SENSEX") return "SENSEX";
  return "NIFTY";
}

function getOptionExchange(symbol) {
  return symbol === "SENSEX" ? "BFO" : "NFO";
}

function getOptionExchangeType(symbol) {
  return symbol === "SENSEX" ? 4 : 2;
}

function selectOptionContracts(symbol) {
  const spot = marketData[symbol]?.price || 0;

  if (!spot || !instrumentMaster.length) {
    return null;
  }

  const exchange = getOptionExchange(symbol);
  const underlying = getUnderlyingName(symbol);

  const rows = instrumentMaster.filter(row => {
    return (
      row &&
      row.exch_seg === exchange &&
      row.name === underlying &&
      row.instrumenttype === "OPTIDX"
    );
  });

  if (!rows.length) {
    return null;
  }

  const expiries = [
    ...new Set(
      rows
        .map(row => row.expiry)
        .filter(Boolean)
    )
  ].sort((a, b) => {
    const da = new Date(a);
    const db = new Date(b);
    return da - db;
  });

  const today = new Date();
  today.setHours(0, 0, 0, 0);

  const expiry = expiries.find(value => {
    const date = new Date(value);
    return !Number.isNaN(date.getTime()) && date >= today;
  });

  if (!expiry) {
    return null;
  }

  const expiryRows = rows.filter(
    row => row.expiry === expiry
  );

  const strikes = [
    ...new Set(
      expiryRows
        .map(row => safeNumber(row.strike) / 100)
        .filter(value => value > 0)
    )
  ].sort((a, b) => a - b);

  if (!strikes.length) {
    return null;
  }

  let atmStrike = strikes.reduce((best, current) => {
    return Math.abs(current - spot) < Math.abs(best - spot)
      ? current
      : best;
  });

  const ce = expiryRows.find(row =>
    row.symbol &&
    row.symbol.endsWith("CE") &&
    safeNumber(row.strike) / 100 === atmStrike
  );

  const pe = expiryRows.find(row =>
    row.symbol &&
    row.symbol.endsWith("PE") &&
    safeNumber(row.strike) / 100 === atmStrike
  );

  if (!ce || !pe) {
    return null;
  }

  return {
    expiry,
    strike: atmStrike,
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

function refreshOptionContracts() {
  let changed = false;

  for (const symbol of Object.keys(INDEXES)) {
    const selected = selectOptionContracts(symbol);

    if (!selected) continue;

    const old = optionContracts[symbol];

    const oldSignature = old
      ? old.CE.token + ":" + old.PE.token
      : "";

    const newSignature =
      selected.CE.token + ":" + selected.PE.token;

    if (oldSignature !== newSignature) {
      optionContracts[symbol] = selected;

      optionData[symbol] = {
        CE: {
          ...selected.CE,
          price: 0
        },
        PE: {
          ...selected.PE,
          price: 0
        }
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
// WEBSOCKET SUBSCRIPTION
// =====================================================

function subscribeIndexTokens() {
  if (!marketSocket || !socketConnected) return;

  const nseTokens = [
    INDEXES.NIFTY.token,
    INDEXES.BANKNIFTY.token
  ];

  try {
    marketSocket.fetchData({
      correlationID: "aaradhya_index_" + Date.now(),
      action: 1,
      mode: 1,
      exchangeType: 1,
      tokens: nseTokens
    });

    marketSocket.fetchData({
      correlationID: "aaradhya_sensex_" + Date.now(),
      action: 1,
      mode: 1,
      exchangeType: 3,
      tokens: [INDEXES.SENSEX.token]
    });

    log("[WS] Index subscriptions sent");
  } catch (error) {
    log("[WS SUBSCRIBE ERROR]", error.message);
  }
}

function subscribeOptionTokens() {
  if (!marketSocket || !socketConnected) return;

  const groups = {
    2: [],
    4: []
  };

  for (const symbol of Object.keys(optionContracts)) {
    const contract = optionContracts[symbol];

    if (!contract) continue;

    const exchangeType = getOptionExchangeType(symbol);

    groups[exchangeType].push(contract.CE.token);
    groups[exchangeType].push(contract.PE.token);
  }

  for (const exchangeType of [2, 4]) {
    const tokens = [...new Set(groups[exchangeType])];

    if (!tokens.length) continue;

    try {
      marketSocket.fetchData({
        correlationID: "aaradhya_options_" + Date.now(),
        action: 1,
        mode: 1,
        exchangeType,
        tokens
      });
    } catch (error) {
      log("[OPTION SUBSCRIBE ERROR]", error.message);
    }
  }
}

// =====================================================
// MARKET TICK HANDLER
// =====================================================

function addTickHistory(symbol, price) {
  const history = tickHistory[symbol];

  history.push({
    price,
    time: Date.now()
  });

  if (history.length > 500) {
    history.shift();
  }
}

function handleMarketTick(tick) {
  if (!tick) return;

  const token = String(tick.token || "");
  const rawPrice = safeNumber(
    tick.last_traded_price ??
    tick.lastTradedPrice ??
    tick.ltp
  );

  if (!token || rawPrice <= 0) return;

  const price = rawPrice / 100;

  for (const symbol of Object.keys(INDEXES)) {
    if (token === INDEXES[symbol].token) {
      const item = marketData[symbol];

      if (!item.previousPrice) {
        item.previousPrice = price;
      }

      item.price = price;
      item.change = price - item.previousPrice;

      item.changePercent = item.previousPrice
        ? (item.change / item.previousPrice) * 100
        : 0;

      item.updatedAt = new Date().toISOString();

      addTickHistory(symbol, price);

      sendSSE("market", getMarketSnapshot());

      if (!optionContracts[symbol]) {
        refreshOptionContracts();
      }

      continue;
    }
  }

  for (const symbol of Object.keys(optionContracts)) {
    const contracts = optionContracts[symbol];

    if (!contracts) continue;

    for (const side of ["CE", "PE"]) {
      const contract = contracts[side];

      if (contract && token === contract.token) {
        const value = {
          ...contract,
          price
        };

        optionData[symbol][side] = value;

        if (paperTrading.positions.length) {
          updatePaperPositions();
        }

        sendSSE("options", optionData);
      }
    }
  }
}

// =====================================================
// WEBSOCKET CONNECTION
// =====================================================

function scheduleReconnect() {
  if (reconnectTimer) return;

  const delay = reconnectDelay;

  log("[WS] Reconnect scheduled in " + delay + "ms");

  reconnectTimer = setTimeout(async () => {
    reconnectTimer = null;

    try {
      if (!sessionData) {
        await loginAngelOne();
      }

      await connectMarketSocket();
    } catch (error) {
      log("[WS RECONNECT ERROR]", error.message);
      reconnectDelay = Math.min(reconnectDelay * 2, 60000);
      scheduleReconnect();
    }
  }, delay);
}

async function connectMarketSocket() {
  if (socketConnecting || socketConnected) return;

  if (!sessionData) {
    await loginAngelOne();
  }

  if (!sessionData.feedToken) {
    throw new Error("Feed Token missing. WebSocket cannot connect.");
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
      if (generation !== socketGeneration) return;
      handleMarketTick(tick);
    });

    ws.on("error", error => {
      if (generation !== socketGeneration) return;

      log("[WS ERROR]", error?.message || error);
    });

    ws.on("close", () => {
      if (generation !== socketGeneration) return;

      log("[WS] Connection closed");

      socketConnected = false;
      socketConnecting = false;
      marketSocket = null;

      scheduleReconnect();
    });

    await ws.connect();

    if (generation !== socketGeneration) {
      try {
        ws.close();
      } catch (_) {}
      return;
    }

    socketConnected = true;
    socketConnecting = false;
    reconnectDelay = 5000;

    log("[WS] Connected successfully");

    subscribeIndexTokens();

    await sleep(1500);

    refreshOptionContracts();
    subscribeOptionTokens();

    sendSSE("connection", {
      connected: true
    });

  } catch (error) {
    socketConnecting = false;
    socketConnected = false;

    log("[WS CONNECT ERROR]", error.message);

    scheduleReconnect();
  }
}

async function reconnectAngelOne() {
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }

  socketGeneration++;

  const oldSocket = marketSocket;

  marketSocket = null;
  socketConnected = false;
  socketConnecting = false;

  if (oldSocket) {
    try {
      oldSocket.close();
    } catch (_) {}
  }

  sessionData = null;
  await loginAngelOne();
  await connectMarketSocket();
}

// =====================================================
// INDICATORS
// =====================================================

function calculateEMA(values, period) {
  if (values.length < period) return null;

  const multiplier = 2 / (period + 1);

  let ema = values
    .slice(0, period)
    .reduce((a, b) => a + b, 0) / period;

  for (let i = period; i < values.length; i++) {
    ema =
      (values[i] - ema) * multiplier + ema;
  }

  return ema;
}

function calculateRSI(values, period = 14) {
  if (values.length <= period) return null;

  let gains = 0;
  let losses = 0;

  for (let i = values.length - period; i < values.length; i++) {
    const change = values[i] - values[i - 1];

    if (change >= 0) gains += change;
    else losses += Math.abs(change);
  }

  if (losses === 0) return 100;

  const rs = gains / losses;

  return 100 - 100 / (1 + rs);
}

function calculateMACD(values) {
  const fast = calculateEMA(values, 12);
  const slow = calculateEMA(values, 26);

  if (fast === null || slow === null) return null;

  return {
    macd: fast - slow,
    signal: null,
    histogram: null
  };
}

function getIndicators(symbol) {
  const values = tickHistory[symbol].map(x => x.price);

  return {
    EMA9: calculateEMA(values, 9),
    EMA21: calculateEMA(values, 21),
    EMA50: calculateEMA(values, 50),
    RSI14: calculateRSI(values, 14),
    MACD: calculateMACD(values),
    source: "LIVE_TICK_HISTORY"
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
    const ltp = getOptionPrice(
      position.symbol,
      position.side
    );

    if (ltp > 0) {
      position.ltp = ltp;
      position.pnl =
        (ltp - position.entryPrice) *
        position.quantity;
    }
  }
}

function getPaperSummary() {
  updatePaperPositions();

  const unrealized = paperTrading.positions.reduce(
    (sum, position) => sum + position.pnl,
    0
  );

  return {
    balance: paperTrading.balance,
    initialBalance: paperTrading.initialBalance,
    unrealizedPnL: unrealized,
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

  const contract = optionData[symbol][side];
  const price = getOptionPrice(symbol, side);

  if (!contract || price <= 0) {
    return res.status(400).json({
      success: false,
      error: "Option live price unavailable"
    });
  }

  const totalCost = price * quantity;

  if (totalCost > paperTrading.balance) {
    return res.status(400).json({
      success: false,
      error: "Insufficient paper balance"
    });
  }

  paperTrading.balance -= totalCost;

  const position = {
    id: paperTrading.nextId++,
    symbol,
    side,
    optionSymbol: contract.symbol,
    quantity,
    entryPrice: price,
    ltp: price,
    pnl: 0,
    createdAt: new Date().toISOString()
  };

  paperTrading.positions.push(position);

  paperTrading.history.unshift({
    type: "BUY",
    ...position
  });

  res.json({
    success: true,
    position,
    summary: getPaperSummary()
  });
});

app.post("/api/paper/sell", (req, res) => {
  const id = safeNumber(req.body.id);

  const index = paperTrading.positions.findIndex(
    position => position.id === id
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
      error: "Live option price unavailable"
    });
  }

  const pnl =
    (price - position.entryPrice) *
    position.quantity;

  const proceeds = price * position.quantity;

  paperTrading.balance += proceeds;

  paperTrading.positions.splice(index, 1);

  const closed = {
    ...position,
    exitPrice: price,
    pnl,
    closedAt: new Date().toISOString()
  };

  paperTrading.history.unshift({
    type: "SELL",
    ...closed
  });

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
// HISTORICAL CANDLES
// =====================================================

function getCandleToken(symbol) {
  return INDEXES[symbol]?.token || null;
}

function formatCandleDate(date) {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23"
  }).formatToParts(date);

  const get = type =>
    parts.find(p => p.type === type)?.value || "00";

  return (
    get("year") + "-" +
    get("month") + "-" +
    get("day") + " " +
    get("hour") + ":" +
    get("minute")
  );
}

app.get("/api/candles", async (req, res) => {
  try {
    if (!smartApi || !sessionData) {
      return res.status(503).json({
        success: false,
        error: "Angel One session not available"
      });
    }

    const symbol = String(
      req.query.symbol || "NIFTY"
    ).toUpperCase();

    const interval = String(
      req.query.interval || "FIVE_MINUTE"
    ).toUpperCase();

    const allowedIntervals = [
      "ONE_MINUTE",
      "THREE_MINUTE",
      "FIVE_MINUTE",
      "TEN_MINUTE",
      "FIFTEEN_MINUTE",
      "THIRTY_MINUTE",
      "ONE_HOUR",
      "ONE_DAY"
    ];

    if (!allowedIntervals.includes(interval)) {
      return res.status(400).json({
        success: false,
        error: "Invalid candle interval"
      });
    }

    const token = getCandleToken(symbol);

    if (!token) {
      return res.status(400).json({
        success: false,
        error: "Invalid symbol"
      });
    }

    const now = new Date();
    const from = new Date(now.getTime() - 5 * 86400000);

    const exchange = symbol === "SENSEX" ? "BSE" : "NSE";

    const response = await smartApi.getCandleData({
      exchange,
      symboltoken: token,
      interval,
      fromdate: formatCandleDate(from),
      todate: formatCandleDate(now)
    });

    if (!response || response.status !== true) {
      return res.status(502).json({
        success: false,
        error: response?.message || "Candle data unavailable"
      });
    }

    const candles = (response.data || []).map(row => ({
      time: Math.floor(new Date(row[0]).getTime() / 1000),
      open: safeNumber(row[1]),
      high: safeNumber(row[2]),
      low: safeNumber(row[3]),
      close: safeNumber(row[4]),
      volume: safeNumber(row[5])
    }));

    res.json({
      success: true,
      symbol,
      interval,
      candles
    });

  } catch (error) {
    log("[CANDLE ERROR]", error.message);

    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});

// =====================================================
// API: STATUS
// =====================================================

app.get("/api/status", (req, res) => {
  res.json({
    success: true,
    version: "V15",
    mode: "PAPER_TRADING_ONLY",
    realOrdersEnabled: REAL_ORDERS_ENABLED,
    angelConnected: Boolean(sessionData),
    websocketConnected: socketConnected,
    marketOpen: marketOpen(),
    markets: getMarketSnapshot(),
    options: optionData,
    paperTrading: getPaperSummary(),
    indicators: {
      NIFTY: getIndicators("NIFTY"),
      BANKNIFTY: getIndicators("BANKNIFTY"),
      SENSEX: getIndicators("SENSEX")
    },
    serverTime: new Date().toISOString()
  });
});

// =====================================================
// API: MARKETS
// =====================================================

app.get("/api/markets", (req, res) => {
  res.json({
    success: true,
    markets: getMarketSnapshot()
  });
});

// =====================================================
// API: OPTIONS
// =====================================================

app.get("/api/options", (req, res) => {
  res.json({
    success: true,
    options: optionData,
    contracts: optionContracts
  });
});

// =====================================================
// API: LIVE STREAM
// =====================================================

app.get("/api/live-stream", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");
  res.setHeader("X-Accel-Buffering", "no");

  res.flushHeaders?.();

  sseClients.add(res);

  res.write(
    "event: market\n" +
    "data: " + JSON.stringify(getMarketSnapshot()) +
    "\n\n"
  );

  res.write(
    "event: options\n" +
    "data: " + JSON.stringify(optionData) +
    "\n\n"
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
// API: RECONNECT
// =====================================================

app.post("/api/reconnect", async (req, res) => {
  try {
    await reconnectAngelOne();

    res.json({
      success: true,
      message: "Angel One reconnect started"
    });
  } catch (error) {
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});

// =====================================================
// API: HEALTH
// =====================================================

app.get("/health", (req, res) => {
  res.json({
    success: true,
    status: "running",
    version: "V15",
    websocketConnected: socketConnected,
    realOrdersEnabled: false,
    time: new Date().toISOString()
  });
});

// =====================================================
// API: REAL ORDER BLOCK
// =====================================================

app.all(/^\/api\/order(?:\/.*)?$/, (req, res) => {
  return res.status(403).json({
    success: false,
    error: "REAL TRADING DISABLED",
    mode: "PAPER_ONLY"
  });
});

// =====================================================
// START SERVER
// =====================================================

app.listen(PORT, async () => {
  console.log("");
  console.log("======================================");
  console.log(" AARADHYA TRADING BOT V15");
  console.log(" Port:", PORT);
  console.log(" Mode: PAPER TRADING ONLY");
  console.log(" Real orders enabled:", REAL_ORDERS_ENABLED);
  console.log("======================================");

  await loadInstrumentMaster();

  try {
    await loginAngelOne();
    await connectMarketSocket();
  } catch (error) {
    log("[STARTUP] Angel One connection error:", error.message);
    log("[STARTUP] Waiting for valid credentials");
    scheduleReconnect();
  }

  setInterval(() => {
    if (socketConnected) {
      refreshOptionContracts();
    }
  }, 60000);

  setInterval(() => {
    sendSSE("market", getMarketSnapshot());
    sendSSE("options", optionData);
  }, 5000);

  setInterval(() => {
    if (!socketConnected && !socketConnecting && !reconnectTimer) {
      scheduleReconnect();
    }
  }, 15000);
});

// =====================================================
// PROCESS ERROR HANDLING
// =====================================================

process.on("unhandledRejection", error => {
  log("[UNHANDLED REJECTION]", error?.message || error);
});

process.on("uncaughtException", error => {
  log("[UNCAUGHT EXCEPTION]", error.message);
});
