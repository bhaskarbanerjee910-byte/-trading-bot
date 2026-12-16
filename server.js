
require("dotenv").config();

const express = require("express");
const path = require("path");
const { SmartAPI, WebSocketV2 } = require("smartapi-javascript");
const { authenticator } = require("otplib");

const app = express();

app.use(express.json({ limit: "100kb" }));
app.use(express.static(path.join(__dirname, "public")));

const PORT = Number(process.env.PORT) || 3000;
const REAL_ORDERS_ENABLED = false;

const MARKETS = {
  NIFTY: {
    name: "NIFTY 50",
    exchange: "NSE",
    exchangeType: 1,
    token: "99926000",
    optionExchange: "NFO",
    optionExchangeType: 2
  },
  BANKNIFTY: {
    name: "BANK NIFTY",
    exchange: "NSE",
    exchangeType: 1,
    token: "99926009",
    optionExchange: "NFO",
    optionExchangeType: 2
  },
  SENSEX: {
    name: "SENSEX",
    exchange: "BSE",
    exchangeType: 3,
    token: "99919000",
    optionExchange: "BFO",
    optionExchangeType: 4
  }
};

const INTERVALS = {
  ONE_MINUTE: "ONE_MINUTE",
  FIVE_MINUTE: "FIVE_MINUTE",
  FIFTEEN_MINUTE: "FIFTEEN_MINUTE",
  ONE_HOUR: "ONE_HOUR"
};

const MARKET_KEYS = Object.keys(MARKETS);

let smartApi = null;
let marketSocket = null;
let socketConnected = false;
let loginInProgress = false;
let socketConnecting = false;

let reconnectTimer = null;
let optionRefreshTimer = null;

let authToken = null;
let feedToken = null;
let refreshToken = null;

const marketData = {};
const candleCache = new Map();

const optionMaster = [];
const optionPairs = {};
const optionPrices = {};
const optionSubscriptions = new Set();

const OPTION_MASTER_URL =
  "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json";

const OPTION_MASTER_REFRESH_MS = 6 * 60 * 60 * 1000;
const OPTION_PAIR_REFRESH_MS = 30000;
const OPTION_STALE_MS = 15000;

let optionMasterLoadedAt = 0;
let optionMasterLoading = false;

const paperTrading = {
  enabled: false,
  running: false,
  emergencyStop: false,
  balance: 100000,
  initialBalance: 100000,
  position: null,
  trades: [],
  settings: {
    riskPercent: 1,
    rewardRisk: 2,
    quantity: 1
  }
};

const sseClients = new Set();

function nowISO() {
  return new Date().toISOString();
}

function log(...args) {
  console.log(new Date().toISOString(), ...args);
}

function safeNumber(value, fallback = 0) {
  const number = Number(value);
  return Number.isFinite(number) ? number : fallback;
}

function normalizePrice(value) {
  const number = safeNumber(value, 0);

  if (!number) return 0;
  if (number > 10000000) return number / 100000;
  if (number > 100000) return number / 100;

  return number;
}

// ==========================================
// ANGEL ONE ENVIRONMENT VARIABLES
// ==========================================

function getCredentials() {
  return {
    apiKey: String(
      process.env.ANGEL_API_KEY || ""
    ).trim(),

    clientCode: String(
      process.env.ANGEL_CLIENT_CODE ||
      process.env.ANGEL_CLIENT_ID ||
      ""
    ).trim(),

    password: String(
      process.env.ANGEL_PASSWORD ||
      process.env.ANGEL_PIN ||
      ""
    ).trim(),

    totpSecret: String(
      process.env.ANGEL_TOTP_SECRET || ""
    ).trim()
  };
}

function credentialsReady() {
  const c = getCredentials();

  return Boolean(
    c.apiKey &&
    c.clientCode &&
    c.password &&
    c.totpSecret
  );
}

function getMarketState(key) {
  if (!marketData[key]) {
    marketData[key] = {
      key,
      name: MARKETS[key].name,
      price: null,
      open: null,
      high: null,
      low: null,
      close: null,
      change: 0,
      changePercent: 0,
      volume: 0,
      lastUpdate: null,
      connected: false,
      history: []
    };
  }

  return marketData[key];
}

MARKET_KEYS.forEach(getMarketState);

// ==========================================
// SMART API LOGIN
// ==========================================

function createSmartApi() {
  const credentials = getCredentials();

  if (!credentials.apiKey) {
    throw new Error("ANGEL_API_KEY is missing");
  }

  smartApi = new SmartAPI({
    api_key: credentials.apiKey
  });

  return smartApi;
}

async function loginAngelOne(force = false) {
  if (loginInProgress) return false;

  if (!credentialsReady()) {
    log("[LOGIN] Missing Angel One environment variables");
    return false;
  }

  if (!force && authToken && feedToken && smartApi) {
    return true;
  }

  loginInProgress = true;

  try {
    const credentials = getCredentials();

    createSmartApi();

    const totp = authenticator.generate(
      credentials.totpSecret
    );

    const response = await smartApi.generateSession(
      credentials.clientCode,
      credentials.password,
      totp
    );

    if (
      !response ||
      response.status !== true ||
      !response.data ||
      !response.data.jwtToken ||
      !response.data.feedToken
    ) {
      authToken = null;
      feedToken = null;

      log("[LOGIN] Failed:", response);
      return false;
    }

    authToken = response.data.jwtToken;
    refreshToken = response.data.refreshToken;
    feedToken = response.data.feedToken;

    log("[LOGIN] Angel One login successful");

    return true;
  } catch (error) {
    log("[LOGIN ERROR]", error.message || error);
    return false;
  } finally {
    loginInProgress = false;
  }
}

// ==========================================
// WEBSOCKET V2 CONFIGURATION
// ==========================================

function getWebSocketConfig() {
  const credentials = getCredentials();

  if (
    !credentials.clientCode ||
    !credentials.apiKey ||
    !authToken ||
    !feedToken
  ) {
    throw new Error(
      "Missing WebSocket credentials: check client code, API key, JWT and feed token"
    );
  }

  return {
    clientcode: String(credentials.clientCode),
    jwttoken: String(authToken),
    apikey: String(credentials.apiKey),
    feedtype: String(feedToken)
  };
}

// ==========================================
// MARKET DATA
// ==========================================

function updateMarketPrice(key, price, tick = {}) {
  const state = getMarketState(key);

  state.price = Number(price);
  state.lastUpdate = Date.now();
  state.connected = true;

  if (tick.open_price_of_the_day !== undefined) {
    state.open = normalizePrice(tick.open_price_of_the_day);
  }

  if (tick.high_price_of_the_day !== undefined) {
    state.high = normalizePrice(tick.high_price_of_the_day);
  }

  if (tick.low_price_of_the_day !== undefined) {
    state.low = normalizePrice(tick.low_price_of_the_day);
  }

  if (tick.closed_price !== undefined) {
    state.close = normalizePrice(tick.closed_price);
  }

  if (tick.volume_trade_for_the_day !== undefined) {
    state.volume = safeNumber(tick.volume_trade_for_the_day);
  }

  if (state.close && state.close > 0) {
    state.change = state.price - state.close;
    state.changePercent =
      (state.change / state.close) * 100;
  }

  state.history.push({
    time: Date.now(),
    price: state.price
  });

  if (state.history.length > 500) {
    state.history.shift();
  }

  maybeRefreshOptions(key);
}

function getMarketKeyByToken(token) {
  for (const key of MARKET_KEYS) {
    if (MARKETS[key].token === String(token)) {
      return key;
    }
  }

  return null;
}

function extractIndexPrice(tick) {
  if (!tick) return 0;

  const candidates = [
    tick.last_traded_price,
    tick.lastTradedPrice,
    tick.ltp,
    tick.close
  ];

  for (const value of candidates) {
    const price = normalizePrice(value);
    if (price > 0) return price;
  }

  return 0;
}

function handleMarketTick(message) {
  try {
    const ticks = Array.isArray(message) ? message : [message];

    for (const tick of ticks) {
      if (!tick) continue;

      const token =
        tick.token ||
        tick.symbolToken ||
        tick.symboltoken;

      const key = getMarketKeyByToken(token);

      if (!key) continue;

      const price = extractIndexPrice(tick);

      if (price > 0) {
        updateMarketPrice(key, price, tick);
        checkPaperPosition();
      }
    }
  } catch (error) {
    log("[TICK ERROR]", error.message || error);
  }
}

// ==========================================
// INDEX SUBSCRIPTION
// ==========================================

function subscribeIndexTokens(ws) {
  const requests = [
    {
      correlationID: "aaradhya_nifty",
      action: 1,
      mode: 2,
      exchangeType: 1,
      tokens: ["99926000"]
    },
    {
      correlationID: "aaradhya_banknifty",
      action: 1,
      mode: 2,
      exchangeType: 1,
      tokens: ["99926009"]
    },
    {
      correlationID: "aaradhya_sensex",
      action: 1,
      mode: 2,
      exchangeType: 3,
      tokens: ["99919000"]
    }
  ];

  for (const request of requests) {
    try {
      ws.fetchData(request);
      log("[INDEX SUBSCRIBE]", request.tokens[0]);
    } catch (error) {
      log("[INDEX SUBSCRIBE ERROR]", error.message || error);
    }
  }
}

// ==========================================
// WEBSOCKET CONNECTION
// ==========================================

async function connectMarketSocket() {
  if (socketConnected || socketConnecting) {
    return socketConnected;
  }

  socketConnecting = true;

  try {
    if (!authToken || !feedToken) {
      const loggedIn = await loginAngelOne();

      if (!loggedIn) {
        throw new Error("Angel One login failed");
      }
    }

    const config = getWebSocketConfig();

    const ws = new WebSocketV2(config);

    marketSocket = ws;

    ws.on("tick", (message) => {
      handleMarketTick(message);
      handleOptionTick(message);
    });

    ws.on("connect", () => {
      socketConnected = true;
      socketConnecting = false;

      log("[WEBSOCKET] Connected");

      subscribeIndexTokens(ws);

      setTimeout(() => {
        if (marketSocket !== ws || !socketConnected) return;

        refreshOptionContracts().catch((error) => {
          log("[OPTIONS INITIALIZATION]", error.message || error);
        });
      }, 5000);

      startOptionRefreshTimer();
    });

    ws.on("error", (error) => {
      log("[WEBSOCKET ERROR]", error.message || error);
    });

    ws.on("close", () => {
      if (marketSocket === ws) {
        marketSocket = null;
        socketConnected = false;
        socketConnecting = false;
      }

      log("[WEBSOCKET] Disconnected");

      scheduleReconnect();
    });

    await ws.connect();

    return true;
  } catch (error) {
    socketConnected = false;
    socketConnecting = false;

    log("[WEBSOCKET CONNECTION ERROR]", error.message || error);

    scheduleReconnect();

    return false;
  }
}

function scheduleReconnect() {
  if (reconnectTimer) return;

  reconnectTimer = setTimeout(async () => {
    reconnectTimer = null;

    socketConnected = false;
    socketConnecting = false;

    try {
      await connectMarketSocket();
    } catch (error) {
      log("[RECONNECT ERROR]", error.message || error);
    }
  }, 10000);
}

function closeMarketSocket() {
  const ws = marketSocket;

  marketSocket = null;
  socketConnected = false;
  socketConnecting = false;

  optionSubscriptions.clear();

  if (ws) {
    try {
      ws.close();
    } catch (error) {
      log("[SOCKET CLOSE ERROR]", error.message || error);
    }
  }
}

// ==========================================
// OPTION MASTER
// ==========================================

async function downloadOptionMaster() {
  if (optionMasterLoading) return false;

  optionMasterLoading = true;

  try {
    const response = await fetch(OPTION_MASTER_URL);

    if (!response.ok) {
      throw new Error(
        "Instrument master HTTP " + response.status
      );
    }

    const rows = await response.json();

    if (!Array.isArray(rows)) {
      throw new Error("Invalid instrument master");
    }

    const newContracts = [];

    for (const row of rows) {
      if (!row) continue;

      if (
        String(row.instrumenttype).toUpperCase() !== "OPTIDX"
      ) {
        continue;
      }

      const exchange = String(
        row.exch_seg || ""
      ).toUpperCase();

      if (exchange !== "NFO" && exchange !== "BFO") {
        continue;
      }

      const name = String(row.name || "").toUpperCase();

      const marketKey = MARKET_KEYS.find(
        (key) => key === name
      );

      if (!marketKey) continue;

      const strike = safeNumber(row.strike) / 100;

      if (!strike || !row.token || !row.expiry) continue;

      newContracts.push({
        market: marketKey,
        token: String(row.token),
        symbol: String(row.symbol || ""),
        name,
        expiry: String(row.expiry),
        strike,
        lotSize: safeNumber(row.lotsize, 1),
        exchange,
        exchangeType: exchange === "BFO" ? 4 : 2,
        instrumentType: "OPTIDX"
      });
    }

    if (!newContracts.length) {
      throw new Error("No matching index option contracts found");
    }

    optionMaster.length = 0;
    optionMaster.push(...newContracts);

    optionMasterLoadedAt = Date.now();

    log(
      "[OPTIONS] Instrument master loaded:",
      optionMaster.length
    );

    return true;
  } catch (error) {
    log("[OPTIONS MASTER ERROR]", error.message || error);
    return false;
  } finally {
    optionMasterLoading = false;
  }
}

// ==========================================
// EXPIRY
// ==========================================

function parseExpiry(value) {
  if (!value) return null;

  const months = {
    JAN: 0, FEB: 1, MAR: 2, APR: 3,
    MAY: 4, JUN: 5, JUL: 6, AUG: 7,
    SEP: 8, OCT: 9, NOV: 10, DEC: 11
  };

  const text = String(value).toUpperCase();

  let match = text.match(/^(\d{2})([A-Z]{3})(\d{4})$/);

  if (match) {
    const month = months[match[2]];

    if (month === undefined) return null;

    return new Date(
      Number(match[3]),
      month,
      Number(match[1])
    );
  }

  match = text.match(/^(\d{4})-(\d{2})-(\d{2})$/);

  if (match) {
    return new Date(
      Number(match[1]),
      Number(match[2]) - 1,
      Number(match[3])
    );
  }

  const date = new Date(value);

  return Number.isNaN(date.getTime()) ? null : date;
}

function getAvailableExpiries(marketKey) {
  const today = new Date();

  today.setHours(0, 0, 0, 0);

  const expiries = new Map();

  for (const contract of optionMaster) {
    if (contract.market !== marketKey) continue;

    const date = parseExpiry(contract.expiry);

    if (!date) continue;

    date.setHours(0, 0, 0, 0);

    if (date < today) continue;

    expiries.set(contract.expiry, date);
  }

  return Array.from(expiries.entries())
    .sort((a, b) => a[1] - b[1])
    .map((entry) => entry[0]);
}

// ==========================================
// ATM CE / PE
// ==========================================

function selectAtmPair(marketKey) {
  const market = getMarketState(marketKey);

  if (!market.price) return null;

  const contracts = optionMaster.filter(
    (item) => item.market === marketKey
  );

  if (!contracts.length) return null;

  const expiries = getAvailableExpiries(marketKey);

  if (!expiries.length) return null;

  const expiry = expiries[0];

  const expiryContracts = contracts.filter(
    (item) => item.expiry === expiry
  );

  const strikes = [
    ...new Set(expiryContracts.map((item) => item.strike))
  ].sort((a, b) => a - b);

  if (!strikes.length) return null;

  let atmStrike = strikes[0];
  let minDiff = Math.abs(atmStrike - market.price);

  for (const strike of strikes) {
    const diff = Math.abs(strike - market.price);

    if (diff < minDiff) {
      minDiff = diff;
      atmStrike = strike;
    }
  }

  const ce = expiryContracts.find(
    (item) =>
      item.strike === atmStrike &&
      item.symbol.endsWith("CE")
  );

  const pe = expiryContracts.find(
    (item) =>
      item.strike === atmStrike &&
      item.symbol.endsWith("PE")
  );

  if (!ce || !pe) return null;

  return {
    market: marketKey,
    expiry,
    strike: atmStrike,
    ce,
    pe,
    updatedAt: Date.now()
  };
}

// ==========================================
// OPTION SUBSCRIPTION
// ==========================================

function subscribeOptionToken(contract) {
  if (!socketConnected || !marketSocket || !contract) return;

  const key = contract.exchange + ":" + contract.token;

  if (optionSubscriptions.has(key)) return;

  try {
    marketSocket.fetchData({
      correlationID: "aaradhya_option_" + contract.token,
      action: 1,
      mode: 2,
      exchangeType: contract.exchangeType,
      tokens: [contract.token]
    });

    optionSubscriptions.add(key);

    log(
      "[OPTIONS] SUBSCRIBE",
      contract.symbol,
      contract.token
    );
  } catch (error) {
    log("[OPTIONS SUBSCRIPTION ERROR]", error.message || error);
  }
}

function unsubscribeOptionToken(contract) {
  if (!socketConnected || !marketSocket || !contract) return;

  const key = contract.exchange + ":" + contract.token;

  if (!optionSubscriptions.has(key)) return;

  try {
    marketSocket.fetchData({
      correlationID: "aaradhya_unsubscribe_" + contract.token,
      action: 0,
      mode: 2,
      exchangeType: contract.exchangeType,
      tokens: [contract.token]
    });

    optionSubscriptions.delete(key);
  } catch (error) {
    log("[OPTIONS UNSUBSCRIBE ERROR]", error.message || error);
  }
}

async function refreshOptionContracts() {
  if (
    Date.now() - optionMasterLoadedAt > OPTION_MASTER_REFRESH_MS ||
    optionMaster.length === 0
  ) {
    const loaded = await downloadOptionMaster();

    if (!loaded) {
      log("[OPTIONS REFRESH] Master download failed");
      return;
    }
  }

  if (!optionMaster.length) {
    log("[OPTIONS REFRESH] No option contracts available");
    return;
  }

  for (const marketKey of MARKET_KEYS) {
    const newPair = selectAtmPair(marketKey);

    if (!newPair) {
      log("[OPTIONS REFRESH] Pair not ready:", marketKey);
      continue;
    }

    const oldPair = optionPairs[marketKey];

    const samePair =
      oldPair &&
      oldPair.ce.token === newPair.ce.token &&
      oldPair.pe.token === newPair.pe.token;

    if (samePair) {
      oldPair.updatedAt = Date.now();
      continue;
    }

    if (oldPair) {
      unsubscribeOptionToken(oldPair.ce);
      unsubscribeOptionToken(oldPair.pe);
    }

    optionPairs[marketKey] = newPair;

    subscribeOptionToken(newPair.ce);
    subscribeOptionToken(newPair.pe);

    log(
      "[OPTIONS REFRESH]",
      marketKey,
      "ATM",
      newPair.strike,
      "EXPIRY",
      newPair.expiry
    );
  }
}

function maybeRefreshOptions(marketKey) {
  const pair = optionPairs[marketKey];

  if (!pair) {
    refreshOptionContracts().catch((error) => {
      log("[OPTIONS REFRESH ERROR]", error.message || error);
    });

    return;
  }

  if (Date.now() - pair.updatedAt > OPTION_PAIR_REFRESH_MS) {
    refreshOptionContracts().catch((error) => {
      log("[OPTIONS REFRESH ERROR]", error.message || error);
    });
  }
}

function startOptionRefreshTimer() {
  if (optionRefreshTimer) {
    clearInterval(optionRefreshTimer);
  }

  optionRefreshTimer = setInterval(() => {
    refreshOptionContracts().catch((error) => {
      log("[OPTIONS TIMER ERROR]", error.message || error);
    });
  }, OPTION_PAIR_REFRESH_MS);
}

// ==========================================
// OPTION LIVE TICKS
// ==========================================

function extractOptionPrice(tick) {
  if (!tick) return 0;

  if (tick.last_traded_price !== undefined) {
    return safeNumber(tick.last_traded_price) / 100;
  }

  for (const value of [
    tick.lastTradedPrice,
    tick.ltp,
    tick.close
  ]) {
    const price = normalizePrice(value);

    if (price > 0) return price;
  }

  return 0;
}

function handleOptionTick(message) {
  try {
    const ticks = Array.isArray(message) ? message : [message];

    for (const tick of ticks) {
      if (!tick) continue;

      const token = String(
        tick.token ||
        tick.symbolToken ||
        tick.symboltoken ||
        ""
      );

      if (!token) continue;

      const contract = optionMaster.find(
        (item) => item.token === token
      );

      if (!contract) continue;

      const price = extractOptionPrice(tick);

      if (!price || price <= 0) continue;

      if (!optionPrices[token]) {
        optionPrices[token] = {
          token,
          symbol: contract.symbol,
          market: contract.market,
          price: null,
          previousPrice: null,
          lastUpdate: null,
          history: []
        };
      }

      const state = optionPrices[token];

      state.previousPrice = state.price;
      state.price = price;
      state.lastUpdate = Date.now();

      state.history.push({
        time: Date.now(),
        price
      });

      if (state.history.length > 100) {
        state.history.shift();
      }
    }
  } catch (error) {
    log("[OPTIONS TICK ERROR]", error.message || error);
  }
}

// ==========================================
// OPTION SIGNAL
// ==========================================

function calculateOptionSignal(option) {
  if (!option || option.history.length < 10) {
    return {
      signal: "WAIT",
      confidence: 0,
      reason: "Waiting for live premium data"
    };
  }

  const prices = option.history.map(
    (item) => item.price
  );

  const recent = prices.slice(-10);
  const previous = prices.slice(-20, -10);

  const recentAverage =
    recent.reduce((sum, value) => sum + value, 0) /
    recent.length;

  const previousAverage = previous.length
    ? previous.reduce((sum, value) => sum + value, 0) /
      previous.length
    : recentAverage;

  const first = recent[0];
  const last = recent[recent.length - 1];

  const changePercent =
    first > 0
      ? ((last - first) / first) * 100
      : 0;

  if (
    last > recentAverage &&
    recentAverage > previousAverage &&
    changePercent > 0.15
  ) {
    return {
      signal: "BUY",
      confidence: Math.min(
        95,
        Math.round(60 + changePercent * 5)
      ),
      reason: "Premium momentum positive"
    };
  }

  if (
    last < recentAverage &&
    recentAverage < previousAverage &&
    changePercent < -0.15
  ) {
    return {
      signal: "SELL",
      confidence: Math.min(
        95,
        Math.round(60 + Math.abs(changePercent) * 5)
      ),
      reason: "Premium momentum negative"
    };
  }

  return {
    signal: "WAIT",
    confidence: 50,
    reason: "No clear premium momentum"
  };
}

// ==========================================
// OPTION API DATA
// ==========================================

function getOptionSidePayload(contract) {
  if (!contract) return null;

  const state = optionPrices[contract.token];

  if (!state) {
    return {
      symbol: contract.symbol,
      token: contract.token,
      strike: contract.strike,
      premium: null,
      signal: "WAIT",
      confidence: 0,
      reason: "Waiting for option tick"
    };
  }

  const fresh =
    state.lastUpdate &&
    Date.now() - state.lastUpdate <= OPTION_STALE_MS;

  const signal = fresh
    ? calculateOptionSignal(state)
    : {
        signal: "WAIT",
        confidence: 0,
        reason: "Premium data is stale"
      };

  const premium = fresh ? state.price : null;

  const entry = premium
    ? Number(premium.toFixed(2))
    : null;

  return {
    symbol: contract.symbol,
    token: contract.token,
    strike: contract.strike,
    premium: entry,
    lastUpdate: state.lastUpdate,
    signal: signal.signal,
    confidence: signal.confidence,
    reason: signal.reason,
    entry,
    stopLoss: entry
      ? Number((entry * 0.90).toFixed(2))
      : null,
    target1: entry
      ? Number((entry * 1.10).toFixed(2))
      : null,
    target2: entry
      ? Number((entry * 1.20).toFixed(2))
      : null
  };
}

function getOptionsPayload() {
  const result = {};

  for (const marketKey of MARKET_KEYS) {
    const pair = optionPairs[marketKey];

    if (!pair) {
      result[marketKey] = {
        market: marketKey,
        available: false,
        message: "ATM option pair not available",
        expiries: getAvailableExpiries(marketKey)
      };

      continue;
    }

    result[marketKey] = {
      market: marketKey,
      available: true,
      expiry: pair.expiry,
      strike: pair.strike,
      updatedAt: pair.updatedAt,
      ce: getOptionSidePayload(pair.ce),
      pe: getOptionSidePayload(pair.pe),
      expiries: getAvailableExpiries(marketKey)
    };
  }

  return {
    success: true,
    timestamp: nowISO(),
    masterLoaded: optionMaster.length > 0,
    masterCount: optionMaster.length,
    markets: result
  };
}

// ==========================================
// MARKET STATUS
// ==========================================

function getMarketPayload() {
  const result = {};

  for (const key of MARKET_KEYS) {
    const state = getMarketState(key);

    result[key] = {
      ...state,
      history: undefined
    };
  }

  return result;
}

function calculateEMA(values, period) {
  if (!values || values.length < period) return null;

  const multiplier = 2 / (period + 1);

  let ema =
    values.slice(0, period).reduce(
      (sum, value) => sum + value,
      0
    ) / period;

  for (let i = period; i < values.length; i++) {
    ema =
      (values[i] - ema) * multiplier + ema;
  }

  return ema;
}

function calculateRSI(values, period = 14) {
  if (!values || values.length <= period) return null;

  let gains = 0;
  let losses = 0;

  for (
    let i = values.length - period;
    i < values.length;
    i++
  ) {
    const difference = values[i] - values[i - 1];

    if (difference > 0) gains += difference;
    else losses += Math.abs(difference);
  }

  if (losses === 0) return 100;

  const rs = gains / losses;

  return 100 - 100 / (1 + rs);
}

function getIndexSignal(key) {
  const state = getMarketState(key);

  const prices = state.history.map(
    (item) => item.price
  );

  if (prices.length < 50) {
    return {
      signal: "WAIT",
      reason: "Collecting market data",
      ema9: null,
      ema21: null,
      ema50: null,
      rsi: null
    };
  }

  const ema9 = calculateEMA(prices, 9);
  const ema21 = calculateEMA(prices, 21);
  const ema50 = calculateEMA(prices, 50);
  const rsi = calculateRSI(prices, 14);

  let signal = "WAIT";
  let reason = "No clear trend";

  if (
    ema9 > ema21 &&
    ema21 > ema50 &&
    rsi < 75
  ) {
    signal = "BUY";
    reason = "Bullish EMA alignment";
  } else if (
    ema9 < ema21 &&
    ema21 < ema50 &&
    rsi > 25
  ) {
    signal = "SELL";
    reason = "Bearish EMA alignment";
  }

  return {
    signal,
    reason,
    ema9,
    ema21,
    ema50,
    rsi
  };
}

function getStatusPayload() {
  const markets = getMarketPayload();

  for (const key of MARKET_KEYS) {
    markets[key].technical = getIndexSignal(key);
  }

  return {
    success: true,
    version: "V13",
    timestamp: nowISO(),
    connected: socketConnected,
    angelOneConfigured: credentialsReady(),
    angelOneLoggedIn: Boolean(authToken),
    markets,
    options: getOptionsPayload(),
    paperTrading: {
      enabled: paperTrading.enabled,
      running: paperTrading.running,
      emergencyStop: paperTrading.emergencyStop,
      balance: paperTrading.balance,
      position: paperTrading.position
    },
    paperEnabled: paperTrading.enabled,
    realOrdersEnabled: REAL_ORDERS_ENABLED
  };
}

// ==========================================
// HISTORICAL CANDLES
// ==========================================

function formatAngelDate(date) {
  const d = new Date(date);

  const day = String(d.getDate()).padStart(2, "0");
  const month = String(d.getMonth() + 1).padStart(2, "0");
  const year = d.getFullYear();

  const hours = String(d.getHours()).padStart(2, "0");
  const minutes = String(d.getMinutes()).padStart(2, "0");

  return `${year}-${month}-${day} ${hours}:${minutes}`;
}

function getCandleRange(interval) {
  const end = new Date();
  const start = new Date(end);

  if (interval === "ONE_MINUTE") {
    start.setDate(start.getDate() - 5);
  } else if (interval === "FIVE_MINUTE") {
    start.setDate(start.getDate() - 15);
  } else if (interval === "FIFTEEN_MINUTE") {
    start.setDate(start.getDate() - 30);
  } else {
    start.setDate(start.getDate() - 90);
  }

  return {
    fromdate: formatAngelDate(start),
    todate: formatAngelDate(end)
  };
}

async function fetchCandles(marketKey, interval) {
  if (!MARKETS[marketKey]) {
    throw new Error("Invalid market");
  }

  if (!INTERVALS[interval]) {
    throw new Error("Invalid interval");
  }

  if (!smartApi || !authToken) {
    const loggedIn = await loginAngelOne();

    if (!loggedIn) {
      throw new Error("Angel One login failed");
    }
  }

  const cacheKey = `${marketKey}_${interval}`;

  const cached = candleCache.get(cacheKey);

  if (
    cached &&
    Date.now() - cached.time < 15000
  ) {
    return cached.data;
  }

  const range = getCandleRange(interval);
  const market = MARKETS[marketKey];

  const response = await smartApi.getCandleData({
    exchange: market.exchange,
    symboltoken: market.token,
    interval,
    fromdate: range.fromdate,
    todate: range.todate
  });

  if (
    !response ||
    !response.status ||
    !Array.isArray(response.data)
  ) {
    throw new Error(
      response && response.message
        ? response.message
        : "Historical candle API failed"
    );
  }

  const candles = response.data.map((row) => ({
    time: Math.floor(
      new Date(row[0]).getTime() / 1000
    ),
    open: Number(row[1]),
    high: Number(row[2]),
    low: Number(row[3]),
    close: Number(row[4]),
    volume: Number(row[5] || 0)
  }));

  candleCache.set(cacheKey, {
    time: Date.now(),
    data: candles
  });

  return candles;
}

// ==========================================
// PAPER TRADING
// ==========================================

function calculatePaperQuantity() {
  return Math.max(
    1,
    Number(paperTrading.settings.quantity) || 1
  );
}

function openPaperPosition(key, side) {
  if (paperTrading.emergencyStop) {
    throw new Error("Emergency stop is active");
  }

  if (
    !paperTrading.enabled ||
    !paperTrading.running
  ) {
    throw new Error("Paper trading is not running");
  }

  if (paperTrading.position) {
    throw new Error("A paper position is already open");
  }

  const market = getMarketState(key);

  if (!market.price) {
    throw new Error("Market price is not available");
  }

  const entry = market.price;
  const quantity = calculatePaperQuantity();

  const riskAmount =
    paperTrading.balance *
    (Number(paperTrading.settings.riskPercent) / 100);

  const stopDistance = riskAmount / quantity;

  const stopLoss =
    side === "BUY"
      ? entry - stopDistance
      : entry + stopDistance;

  const rewardDistance =
    stopDistance *
    Number(paperTrading.settings.rewardRisk);

  const target =
    side === "BUY"
      ? entry + rewardDistance
      : entry - rewardDistance;

  paperTrading.position = {
    market: key,
    side,
    entry,
    quantity,
    stopLoss,
    target,
    openedAt: nowISO()
  };

  return paperTrading.position;
}

function closePaperPosition(reason = "MANUAL") {
  const position = paperTrading.position;

  if (!position) {
    throw new Error("No open paper position");
  }

  const current = getMarketState(position.market);

  if (!current.price) {
    throw new Error("Current market price unavailable");
  }

  const exit = current.price;

  const difference =
    position.side === "BUY"
      ? exit - position.entry
      : position.entry - exit;

  const pnl = difference * position.quantity;

  paperTrading.balance += pnl;

  const trade = {
    ...position,
    exit,
    pnl,
    reason,
    closedAt: nowISO()
  };

  paperTrading.trades.unshift(trade);

  if (paperTrading.trades.length > 100) {
    paperTrading.trades.length = 100;
  }

  paperTrading.position = null;

  return trade;
}

function checkPaperPosition() {
  const position = paperTrading.position;

  if (!position) return;

  const market = getMarketState(position.market);

  if (!market.price) return;

  if (position.side === "BUY") {
    if (market.price <= position.stopLoss) {
      closePaperPosition("STOP_LOSS");
    } else if (market.price >= position.target) {
      closePaperPosition("TARGET");
    }
  } else {
    if (market.price >= position.stopLoss) {
      closePaperPosition("STOP_LOSS");
    } else if (market.price <= position.target) {
      closePaperPosition("TARGET");
    }
  }
}

// ==========================================
// SERVER SENT EVENTS
// ==========================================

function broadcastEvent(eventName, data) {
  const payload =
    `event: ${eventName}\ndata: ${JSON.stringify(data)}\n\n`;

  for (const client of sseClients) {
    try {
      client.write(payload);
    } catch (error) {
      sseClients.delete(client);
    }
  }
}

app.get("/api/live-stream", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");

  if (res.flushHeaders) res.flushHeaders();

  res.write("event: connected\ndata: {}\n\n");

  sseClients.add(res);

  const keepAlive = setInterval(() => {
    try {
      res.write(": keepalive\n\n");
    } catch (error) {
      clearInterval(keepAlive);
      sseClients.delete(res);
    }
  }, 20000);

  req.on("close", () => {
    clearInterval(keepAlive);
    sseClients.delete(res);
  });
});

// ==========================================
// API ROUTES
// ==========================================

app.get("/api/health", (req, res) => {
  res.json({
    success: true,
    version: "V13",
    status: "online",
    time: nowISO()
  });
});

app.get("/api/status", (req, res) => {
  checkPaperPosition();
  res.json(getStatusPayload());
});

app.get("/api/markets", (req, res) => {
  res.json({
    success: true,
    markets: getMarketPayload()
  });
});

app.get("/api/options", (req, res) => {
  res.json(getOptionsPayload());
});

app.get("/api/candles", async (req, res) => {
  try {
    const market = String(
      req.query.market || "NIFTY"
    ).toUpperCase();

    const interval = String(
      req.query.interval || "ONE_MINUTE"
    ).toUpperCase();

    const candles = await fetchCandles(
      market,
      interval
    );

    res.json({
      success: true,
      market,
      interval,
      count: candles.length,
      candles: candles.map((candle) => [
        new Date(candle.time * 1000).toISOString(),
        candle.open,
        candle.high,
        candle.low,
        candle.close,
        candle.volume
      ])
    });
  } catch (error) {
    res.status(500).json({
      success: false,
      error: error.message || "Candle request failed"
    });
  }
});

// ==========================================
// PAPER TRADING API
// ==========================================

app.get("/api/paper/status", (req, res) => {
  res.json({
    success: true,
    paperTrading
  });
});

app.get("/api/paper/trades", (req, res) => {
  res.json({
    success: true,
    trades: paperTrading.trades
  });
});

app.post("/api/paper/start", (req, res) => {
  if (paperTrading.emergencyStop) {
    return res.status(400).json({
      success: false,
      error: "Reset emergency stop first"
    });
  }

  paperTrading.enabled = true;
  paperTrading.running = true;

  res.json({
    success: true,
    message: "Paper trading started",
    paperTrading
  });
});

app.post("/api/paper/stop", (req, res) => {
  paperTrading.running = false;

  res.json({
    success: true,
    message: "Paper trading stopped"
  });
});

app.post("/api/paper/open", (req, res) => {
  try {
    const market = String(
      req.body.market || "NIFTY"
    ).toUpperCase();

    const side = String(
      req.body.side || ""
    ).toUpperCase();

    if (!MARKETS[market]) {
      return res.status(400).json({
        success: false,
        error: "Invalid market"
      });
    }

    if (side !== "BUY" && side !== "SELL") {
      return res.status(400).json({
        success: false,
        error: "Side must be BUY or SELL"
      });
    }

    const position = openPaperPosition(market, side);

    res.json({
      success: true,
      position
    });
  } catch (error) {
    res.status(400).json({
      success: false,
      error: error.message
    });
  }
});

app.post("/api/paper/close", (req, res) => {
  try {
    const trade = closePaperPosition("MANUAL");

    res.json({
      success: true,
      trade
    });
  } catch (error) {
    res.status(400).json({
      success: false,
      error: error.message
    });
  }
});

app.post("/api/paper/emergency-stop", (req, res) => {
  paperTrading.emergencyStop = true;
  paperTrading.running = false;

  let trade = null;

  if (paperTrading.position) {
    try {
      trade = closePaperPosition("EMERGENCY_STOP");
    } catch (error) {
      log("[EMERGENCY CLOSE ERROR]", error.message);
    }
  }

  res.json({
    success: true,
    message: "Emergency stop activated",
    trade
  });
});

app.post("/api/paper/reset-emergency", (req, res) => {
  paperTrading.emergencyStop = false;

  res.json({
    success: true,
    message: "Emergency stop reset"
  });
});

app.post("/api/paper/reset", (req, res) => {
  if (paperTrading.position) {
    return res.status(400).json({
      success: false,
      error: "Close open position before reset"
    });
  }

  paperTrading.balance = paperTrading.initialBalance;
  paperTrading.trades = [];
  paperTrading.running = false;
  paperTrading.enabled = false;
  paperTrading.emergencyStop = false;

  res.json({
    success: true,
    message: "Paper trading reset"
  });
});

app.post("/api/paper/settings", (req, res) => {
  const riskPercent = Number(req.body.riskPercent);
  const rewardRisk = Number(req.body.rewardRisk);
  const quantity = Number(req.body.quantity);

  if (
    !Number.isFinite(riskPercent) ||
    riskPercent <= 0 ||
    riskPercent > 5
  ) {
    return res.status(400).json({
      success: false,
      error: "Risk percent must be between 0 and 5"
    });
  }

  if (
    !Number.isFinite(rewardRisk) ||
    rewardRisk < 1 ||
    rewardRisk > 5
  ) {
    return res.status(400).json({
      success: false,
      error: "Reward risk must be between 1 and 5"
    });
  }

  if (
    !Number.isInteger(quantity) ||
    quantity < 1 ||
    quantity > 100
  ) {
    return res.status(400).json({
      success: false,
      error: "Quantity must be between 1 and 100"
    });
  }

  paperTrading.settings = {
    riskPercent,
    rewardRisk,
    quantity
  };

  res.json({
    success: true,
    settings: paperTrading.settings
  });
});

// ==========================================
// REAL ORDER PLACEMENT DISABLED
// ==========================================

app.use("/api/order", (req, res) => {
  return res.status(403).json({
    success: false,
    error: "Real order placement is disabled"
  });
});

// ==========================================
// RECONNECT API
// ==========================================

app.post("/api/reconnect", async (req, res) => {
  try {
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }

    closeMarketSocket();

    authToken = null;
    feedToken = null;
    refreshToken = null;

    const loggedIn = await loginAngelOne(true);

    if (!loggedIn) {
      return res.status(500).json({
        success: false,
        error: "Angel One login failed"
      });
    }

    const connected = await connectMarketSocket();

    res.json({
      success: connected,
      message: connected
        ? "Reconnect requested"
        : "WebSocket connection failed"
    });
  } catch (error) {
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});

// ==========================================
// PERIODIC BROADCAST
// ==========================================

setInterval(() => {
  checkPaperPosition();

  broadcastEvent("market", getStatusPayload());
  broadcastEvent("options", getOptionsPayload());
}, 1000);

// ==========================================
// ERROR HANDLER
// ==========================================

app.use((error, req, res, next) => {
  log("[SERVER ERROR]", error.message || error);

  if (res.headersSent) {
    return next(error);
  }

  res.status(500).json({
    success: false,
    error: "Internal server error"
  });
});

// ==========================================
// START SERVER
// ==========================================

app.listen(PORT, async () => {
  log("====================================");
  log("AARADHYA TRADING BOT V13");
  log("Server running on port", PORT);
  log("Real orders enabled:", REAL_ORDERS_ENABLED);
  log("====================================");

  if (!credentialsReady()) {
    log("[STARTUP] Angel One credentials missing");
    return;
  }

  const loggedIn = await loginAngelOne();

  if (loggedIn) {
    await connectMarketSocket();
  }
});
