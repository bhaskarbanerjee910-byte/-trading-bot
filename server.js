
require("dotenv").config();

const express = require("express");
const path = require("path");
const {
  SmartAPI,
  WebSocketV2
} = require("smartapi-javascript");
const { authenticator } = require("otplib");

const app = express();

app.use(express.json({ limit: "1mb" }));
app.use(express.static(path.join(__dirname, "public")));

const VERSION = "V19";
const PORT = process.env.PORT || 3000;

const STALE_AFTER_MS = 90000;
const HISTORY_DAYS = 5;
const MAX_CANDLES = 500;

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
  "1": "ONE_MINUTE",
  "5": "FIVE_MINUTE",
  "15": "FIFTEEN_MINUTE"
};

const state = {};

for (const symbol of Object.keys(MARKETS)) {
  state[symbol] = {
    ltp: null,
    previousClose: null,
    lastTickAt: null,
    lastHistoryAt: null,
    tick: null,
    candles: {
      "1": [],
      "5": [],
      "15": []
    },
    signal: null
  };
}

let smartApi = null;
let webSocket = null;
let jwtToken = null;
let feedToken = null;

let angelConnected = false;
let websocketConnected = false;
let loginInProgress = false;
let lastError = null;
let lastServerUpdate = null;

const sseClients = new Set();

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function safeNumber(value) {
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function round(value, digits = 2) {
  if (!Number.isFinite(value)) return null;
  return Number(value.toFixed(digits));
}

function epochMinute(timestamp) {
  return Math.floor(timestamp / 60000) * 60000;
}

function normalizeTimestamp(value) {
  if (typeof value === "number") {
    return value < 1e12 ? value * 1000 : value;
  }

  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : Date.now();
}

function normalizeCandle(row) {
  if (!Array.isArray(row) || row.length < 5) return null;

  const timestamp = normalizeTimestamp(row[0]);
  const open = safeNumber(row[1]);
  const high = safeNumber(row[2]);
  const low = safeNumber(row[3]);
  const close = safeNumber(row[4]);
  const volume = safeNumber(row[5] ?? 0);

  if (
    !Number.isFinite(timestamp) ||
    open === null ||
    high === null ||
    low === null ||
    close === null
  ) {
    return null;
  }

  return {
    time: Math.floor(timestamp / 1000),
    open,
    high,
    low,
    close,
    volume: volume || 0
  };
}

function mergeCandles(existing, incoming) {
  const map = new Map();

  for (const candle of [...existing, ...incoming]) {
    if (candle && Number.isFinite(candle.time)) {
      map.set(candle.time, candle);
    }
  }

  return [...map.values()]
    .sort((a, b) => a.time - b.time)
    .slice(-MAX_CANDLES);
}

function aggregateCandles(list, minutes) {
  if (!Array.isArray(list) || !list.length) return [];

  const bucketSize = minutes * 60;
  const result = new Map();

  for (const candle of list) {
    const bucket = Math.floor(candle.time / bucketSize) * bucketSize;

    if (!result.has(bucket)) {
      result.set(bucket, {
        time: bucket,
        open: candle.open,
        high: candle.high,
        low: candle.low,
        close: candle.close,
        volume: candle.volume || 0
      });
    } else {
      const item = result.get(bucket);
      item.high = Math.max(item.high, candle.high);
      item.low = Math.min(item.low, candle.low);
      item.close = candle.close;
      item.volume += candle.volume || 0;
    }
  }

  return [...result.values()].sort((a, b) => a.time - b.time);
}

function rebuildIntervals(symbol) {
  const one = state[symbol].candles["1"];

  state[symbol].candles["5"] = aggregateCandles(one, 5);
  state[symbol].candles["15"] = aggregateCandles(one, 15);
}

function ema(values, period) {
  if (values.length < period) return null;

  const multiplier = 2 / (period + 1);
  let result = values.slice(0, period)
    .reduce((sum, value) => sum + value, 0) / period;

  for (let i = period; i < values.length; i++) {
    result = values[i] * multiplier +
      result * (1 - multiplier);
  }

  return result;
}

function emaSeries(values, period) {
  if (values.length < period) return [];

  const multiplier = 2 / (period + 1);
  const output = [];

  let current = values.slice(0, period)
    .reduce((sum, value) => sum + value, 0) / period;

  for (let i = period - 1; i < values.length; i++) {
    if (i > period - 1) {
      current = values[i] * multiplier +
        current * (1 - multiplier);
    }

    output.push(current);
  }

  return output;
}

function calculateRSI(values, period = 14) {
  if (values.length <= period) return null;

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

function calculateMACD(values) {
  if (values.length < 35) return null;

  const fast = emaSeries(values, 12);
  const slow = emaSeries(values, 26);

  if (!fast.length || !slow.length) return null;

  const offset = 26 - 12;
  const macdLine = [];

  for (let i = 0; i < slow.length; i++) {
    macdLine.push(slow[i] - fast[i + offset]);
  }

  if (macdLine.length < 9) return null;

  const signalLine = ema(macdLine, 9);
  const macdValue = macdLine[macdLine.length - 1];

  if (signalLine === null) return null;

  return {
    macd: macdValue,
    signal: signalLine,
    histogram: macdValue - signalLine
  };
}

function calculateVWAP(candles) {
  if (!candles.length) return null;

  const today = new Date().toLocaleDateString("en-CA", {
    timeZone: "Asia/Kolkata"
  });

  let totalPV = 0;
  let totalVolume = 0;

  for (const candle of candles) {
    const date = new Date(candle.time * 1000)
      .toLocaleDateString("en-CA", {
        timeZone: "Asia/Kolkata"
      });

    if (date !== today) continue;

    const volume = safeNumber(candle.volume) || 0;
    if (volume <= 0) continue;

    const typicalPrice =
      (candle.high + candle.low + candle.close) / 3;

    totalPV += typicalPrice * volume;
    totalVolume += volume;
  }

  if (totalVolume <= 0) return null;
  return totalPV / totalVolume;
}

function calculateATR(candles, period = 14) {
  if (candles.length <= period) return null;

  const ranges = [];

  for (let i = 1; i < candles.length; i++) {
    const current = candles[i];
    const previous = candles[i - 1];

    const tr = Math.max(
      current.high - current.low,
      Math.abs(current.high - previous.close),
      Math.abs(current.low - previous.close)
    );

    ranges.push(tr);
  }

  if (ranges.length < period) return null;

  let atr = ranges.slice(0, period)
    .reduce((sum, value) => sum + value, 0) / period;

  for (let i = period; i < ranges.length; i++) {
    atr = ((atr * (period - 1)) + ranges[i]) / period;
  }

  return atr;
}

function analyzeTimeframe(candles, interval) {
  if (!Array.isArray(candles) || candles.length < 55) {
    return {
      interval,
      trend: "WAITING",
      ready: false,
      candleCount: candles?.length || 0,
      alignment: null,
      indicators: {}
    };
  }

  const closes = candles.map(c => c.close);
  const last = closes[closes.length - 1];

  const e9 = ema(closes, 9);
  const e21 = ema(closes, 21);
  const e50 = ema(closes, 50);
  const rsi = calculateRSI(closes, 14);
  const macd = calculateMACD(closes);
  const vwap = calculateVWAP(candles);
  const atr = calculateATR(candles, 14);

  if (
    e9 === null ||
    e21 === null ||
    e50 === null ||
    rsi === null
  ) {
    return {
      interval,
      trend: "WAITING",
      ready: false,
      candleCount: candles.length,
      alignment: null,
      indicators: {}
    };
  }

  let upVotes = 0;
  let downVotes = 0;
  let availableVotes = 0;

  function vote(up, down) {
    availableVotes++;
    if (up) upVotes++;
    else if (down) downVotes++;
  }

  vote(e9 > e21 && e21 > e50, e9 < e21 && e21 < e50);
  vote(last > e9, last < e9);
  vote(rsi > 50 && rsi < 70, rsi < 50 && rsi > 30);

  if (macd) {
    vote(macd.histogram > 0, macd.histogram < 0);
  }

  if (vwap !== null) {
    vote(last > vwap, last < vwap);
  }

  const score = availableVotes
    ? Math.round((Math.max(upVotes, downVotes) / availableVotes) * 100)
    : null;

  let trend = "MIXED";

  if (upVotes >= 3 && upVotes > downVotes) {
    trend = "UPWARD TREND";
  } else if (downVotes >= 3 && downVotes > upVotes) {
    trend = "DOWNWARD TREND";
  }

  return {
    interval,
    trend,
    ready: true,
    candleCount: candles.length,
    alignment: score,
    indicators: {
      ema9: round(e9),
      ema21: round(e21),
      ema50: round(e50),
      rsi14: round(rsi),
      macd: macd ? round(macd.macd, 4) : null,
      macdSignal: macd ? round(macd.signal, 4) : null,
      macdHistogram: macd ? round(macd.histogram, 4) : null,
      vwap: round(vwap),
      atr14: round(atr)
    },
    votes: {
      upward: upVotes,
      downward: downVotes,
      available: availableVotes
    }
  };
}

function calculateMarketAnalysis(symbol) {
  const market = state[symbol];

  const one = analyzeTimeframe(market.candles["1"], "1m");
  const five = analyzeTimeframe(market.candles["5"], "5m");
  const fifteen = analyzeTimeframe(market.candles["15"], "15m");

  const analyses = [one, five, fifteen];
  const ready = analyses.every(item => item.ready);

  let trend = "WAITING";
  let alignment = null;

  if (ready) {
    const up = analyses.filter(
      item => item.trend === "UPWARD TREND"
    ).length;

    const down = analyses.filter(
      item => item.trend === "DOWNWARD TREND"
    ).length;

    if (up === 3) trend = "UPWARD TREND";
    else if (down === 3) trend = "DOWNWARD TREND";
    else trend = "MIXED";

    const votes = analyses.reduce(
      (sum, item) => sum + item.votes.available,
      0
    );

    const matching = analyses.reduce(
      (sum, item) => sum + Math.max(
        item.votes.upward,
        item.votes.downward
      ),
      0
    );

    alignment = votes
      ? Math.round((matching / votes) * 100)
      : null;
  }

  return {
    symbol,
    name: MARKETS[symbol].name,
    trend,
    ready,
    alignment,
    alignmentMeaning:
      "Indicator agreement only; not accuracy or probability.",
    timeframes: {
      "1m": one,
      "5m": five,
      "15m": fifteen
    },
    updatedAt: new Date().toISOString()
  };
}

function updateSignals() {
  for (const symbol of Object.keys(MARKETS)) {
    state[symbol].signal = calculateMarketAnalysis(symbol);
  }
}

function addTickCandle(symbol, price, timestamp, volume = 0) {
  const minute = Math.floor(timestamp / 60) * 60;
  const list = state[symbol].candles["1"];

  const last = list[list.length - 1];

  if (last && last.time === minute) {
    last.high = Math.max(last.high, price);
    last.low = Math.min(last.low, price);
    last.close = price;
    last.volume += volume;
  } else {
    list.push({
      time: minute,
      open: last ? last.close : price,
      high: price,
      low: price,
      close: price,
      volume
    });
  }

  state[symbol].candles["1"] =
    list.slice(-MAX_CANDLES);

  rebuildIntervals(symbol);
}

function broadcast(event, data) {
  const payload = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;

  for (const client of sseClients) {
    try {
      client.write(payload);
    } catch (_) {
      sseClients.delete(client);
    }
  }
}

function getMarketData(symbol) {
  const market = state[symbol];
  const age = market.lastTickAt
    ? Date.now() - market.lastTickAt
    : null;

  const dataFresh =
    age !== null && age <= STALE_AFTER_MS;

  return {
    symbol,
    name: MARKETS[symbol].name,
    exchange: MARKETS[symbol].exchange,
    ltp: market.ltp,
    previousClose: market.previousClose,
    change: market.previousClose && market.ltp !== null
      ? round(market.ltp - market.previousClose)
      : null,
    changePercent:
      market.previousClose && market.ltp !== null
        ? round(
            ((market.ltp - market.previousClose) /
              market.previousClose) * 100
          )
        : null,
    lastTickAt: market.lastTickAt
      ? new Date(market.lastTickAt).toISOString()
      : null,
    lastTickAgeMs: age,
    dataFresh,
    dataStatus: dataFresh
      ? "FRESH"
      : market.ltp === null
        ? "WAITING"
        : "STALE",
    signal: market.signal
  };
}

function parseWebSocketTick(message) {
  let token;
  let rawPrice;
  let timestamp = Date.now();
  let volume = 0;

  if (Array.isArray(message)) {
    token = message[0];
    rawPrice = message[3];
  } else if (message && typeof message === "object") {
    token =
      message.token ||
      message.symbolToken ||
      message.tk;

    rawPrice =
      message.last_traded_price ??
      message.lastTradedPrice ??
      message.ltp ??
      message.lp;

    if (message.exchange_timestamp) {
      timestamp = normalizeTimestamp(
        message.exchange_timestamp
      );
    }

    volume = safeNumber(
      message.last_traded_quantity ??
      message.lastTradedQuantity ??
      0
    ) || 0;
  } else {
    return null;
  }

  const marketEntry = Object.entries(MARKETS)
    .find(([, config]) => String(config.token) === String(token));

  if (!marketEntry) return null;

  let price = safeNumber(rawPrice);
  if (price === null) return null;

  // Angel One SDK payloads may represent prices in paise.
  // Keep the value unchanged unless the SDK explicitly confirms
  // the payload's unit in the received message.
  if (message && typeof message === "object") {
    const unit = String(
      message.price_unit || message.priceUnit || ""
    ).toLowerCase();

    if (unit === "paise") price = price / 100;
  }

  if (price <= 0) return null;

  return {
    symbol: marketEntry[0],
    price,
    timestamp,
    volume
  };
}

function handleTick(message) {
  const parsed = parseWebSocketTick(message);
  if (!parsed) return;

  const { symbol, price, timestamp, volume } = parsed;
  const market = state[symbol];

  market.ltp = price;
  market.lastTickAt = timestamp;
  market.tick = message;

  addTickCandle(
    symbol,
    price,
    Math.floor(timestamp / 1000),
    volume
  );

  lastServerUpdate = new Date().toISOString();

  updateSignals();

  broadcast("market", getMarketData(symbol));
  broadcast("signals", getAllSignals());
}

function getAllSignals() {
  const output = {};

  for (const symbol of Object.keys(MARKETS)) {
    output[symbol] = state[symbol].signal ||
      calculateMarketAnalysis(symbol);
  }

  return output;
}

async function loadHistoricalData(symbol) {
  if (!smartApi || !angelConnected) return;

  const config = MARKETS[symbol];

  const to = new Date();
  const from = new Date(
    to.getTime() - HISTORY_DAYS * 24 * 60 * 60 * 1000
  );

  const format = date => {
    const parts = new Intl.DateTimeFormat("en-GB", {
      timeZone: "Asia/Kolkata",
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hourCycle: "h23"
    }).formatToParts(date);

    const values = {};
    for (const part of parts) {
      values[part.type] = part.value;
    }

    return `${values.year}-${values.month}-${values.day} ${values.hour}:${values.minute}`;
  };

  const params = {
    exchange: config.exchange,
    symboltoken: config.token,
    interval: INTERVALS["1"],
    fromdate: format(from),
    todate: format(to)
  };

  try {
    const response = await smartApi.getCandleData(params);

    const rows = response?.data;

    if (!Array.isArray(rows)) {
      throw new Error(
        response?.message || "Historical candle data unavailable"
      );
    }

    const normalized = rows
      .map(normalizeCandle)
      .filter(Boolean);

    state[symbol].candles["1"] = mergeCandles(
      state[symbol].candles["1"],
      normalized
    );

    if (normalized.length) {
      state[symbol].previousClose =
        normalized.length > 1
          ? normalized[normalized.length - 2].close
          : normalized[0].close;
    }

    state[symbol].lastHistoryAt =
      new Date().toISOString();

    rebuildIntervals(symbol);
    updateSignals();

    broadcast("history", {
      symbol,
      candleCount: state[symbol].candles["1"].length
    });

  } catch (error) {
    lastError = `History ${symbol}: ${error.message}`;
    console.error("[HISTORY ERROR]", symbol, error.message);
  }
}

async function loadAllHistory() {
  for (const symbol of Object.keys(MARKETS)) {
    await loadHistoricalData(symbol);
    await sleep(450);
  }
}

function createWebSocket() {
  if (!jwtToken || !feedToken) {
    throw new Error("Angel One session tokens unavailable");
  }

  if (webSocket) {
    try {
      webSocket.close();
    } catch (_) {}
  }

  webSocket = new WebSocketV2({
    jwttoken: jwtToken,
    apikey: process.env.ANGEL_API_KEY,
    clientcode:
      process.env.ANGEL_CLIENT_ID ||
      process.env.ANGEL_CLIENT_CODE,
    feedtoken: feedToken
  });

  webSocket.on("connect", () => {
    websocketConnected = true;
    lastError = null;

    const tokenList = [
      {
        exchangeType: 1,
        tokens: [MARKETS.NIFTY.token, MARKETS.BANKNIFTY.token]
      },
      {
        exchangeType: 3,
        tokens: [MARKETS.SENSEX.token]
      }
    ];

    try {
      webSocket.subscribe(
        `aaradhya_${Date.now()}`,
        3,
        tokenList
      );

      console.log("[WEBSOCKET] Subscribed to markets");
    } catch (error) {
      lastError = `Subscribe: ${error.message}`;
      console.error("[SUBSCRIBE ERROR]", error.message);
    }
  });

  webSocket.on("tick", handleTick);

  webSocket.on("error", error => {
    websocketConnected = false;
    lastError = error?.message || "WebSocket error";
    console.error("[WEBSOCKET ERROR]", lastError);
  });

  webSocket.on("close", () => {
    websocketConnected = false;
    console.log("[WEBSOCKET] Connection closed");
  });

  webSocket.connect();
}

async function loginAngelOne() {
  if (loginInProgress) return;
  loginInProgress = true;

  try {
    const apiKey = process.env.ANGEL_API_KEY;
    const clientCode =
      process.env.ANGEL_CLIENT_ID ||
      process.env.ANGEL_CLIENT_CODE;
    const password =
      process.env.ANGEL_PASSWORD ||
      process.env.ANGEL_PIN;
    const totpSecret = process.env.ANGEL_TOTP_SECRET;

    if (!apiKey || !clientCode || !password || !totpSecret) {
      throw new Error("Angel One environment variables are incomplete");
    }

    smartApi = new SmartAPI({ api_key: apiKey });

    const totp = authenticator.generate(totpSecret);

    const response = await smartApi.generateSession(
      clientCode,
      password,
      totp
    );

    if (
      !response ||
      response.status === false ||
      !response.data
    ) {
      throw new Error(
        response?.message || "Angel One login rejected"
      );
    }

    jwtToken = response.data.jwtToken;
    feedToken = response.data.feedToken;

    if (!jwtToken || !feedToken) {
      throw new Error("Angel One session tokens missing");
    }

    angelConnected = true;
    lastError = null;

    console.log("[ANGEL LOGIN] Session created");

    createWebSocket();

    await loadAllHistory();

  } catch (error) {
    angelConnected = false;
    websocketConnected = false;
    lastError = error.message;

    console.error("[ANGEL LOGIN ERROR]", error.message);
  } finally {
    loginInProgress = false;
  }
}

app.get("/", (req, res) => {
  res.sendFile(path.join(__dirname, "public", "index.html"));
});

app.get("/api/health", (req, res) => {
  res.json({
    ok: true,
    app: "AARADHYA TRADING BOT",
    version: VERSION,
    mode: "LIVE_MARKET_DATA_MONITOR",
    realOrdersEnabled: false,
    timestamp: new Date().toISOString()
  });
});

app.get("/api/status", (req, res) => {
  res.json({
    app: "AARADHYA TRADING BOT",
    version: VERSION,
    mode: "LIVE_MARKET_DATA_MONITOR",
    angelOne: angelConnected,
    websocket: websocketConnected,
    realOrdersEnabled: false,
    lastUpdate: lastServerUpdate,
    lastError,
    markets: Object.keys(MARKETS).map(symbol => ({
      symbol,
      dataStatus: getMarketData(symbol).dataStatus,
      lastTickAt: getMarketData(symbol).lastTickAt,
      lastTickAgeMs: getMarketData(symbol).lastTickAgeMs
    }))
  });
});

app.get("/api/markets", (req, res) => {
  res.json({
    version: VERSION,
    markets: Object.keys(MARKETS).map(getMarketData)
  });
});

app.get("/api/candles", (req, res) => {
  const symbol = String(req.query.market || "NIFTY").toUpperCase();
  const interval = String(req.query.interval || "1");

  if (!MARKETS[symbol]) {
    return res.status(400).json({
      error: "Unknown market"
    });
  }

  if (!["1", "5", "15"].includes(interval)) {
    return res.status(400).json({
      error: "Interval must be 1, 5 or 15"
    });
  }

  res.json({
    symbol,
    interval,
    candles: state[symbol].candles[interval],
    count: state[symbol].candles[interval].length,
    dataFresh: getMarketData(symbol).dataFresh
  });
});

app.get("/api/candles/:symbol", (req, res) => {
  const symbol = String(req.params.symbol).toUpperCase();
  const interval = String(req.query.interval || "1");

  if (!MARKETS[symbol]) {
    return res.status(400).json({
      error: "Unknown market"
    });
  }

  if (!["1", "5", "15"].includes(interval)) {
    return res.status(400).json({
      error: "Interval must be 1, 5 or 15"
    });
  }

  res.json({
    symbol,
    interval,
    candles: state[symbol].candles[interval],
    count: state[symbol].candles[interval].length
  });
});

app.get("/api/signals", (req, res) => {
  updateSignals();

  res.json({
    version: VERSION,
    meaning:
      "Trend and indicator alignment only. Not a trade instruction or accuracy estimate.",
    signals: getAllSignals()
  });
});

app.get("/api/live-stream", (req, res) => {
  res.writeHead(200, {
    "Content-Type": "text/event-stream",
    "Cache-Control": "no-cache",
    Connection: "keep-alive",
    "X-Accel-Buffering": "no"
  });

  res.write("retry: 5000\n\n");

  sseClients.add(res);

  res.write(
    `event: status\ndata: ${JSON.stringify({
      connected: websocketConnected,
      version: VERSION
    })}\n\n`
  );

  req.on("close", () => {
    sseClients.delete(res);
  });
});

app.post("/api/reconnect", async (req, res) => {
  if (loginInProgress) {
    return res.status(409).json({
      ok: false,
      message: "Connection attempt already running"
    });
  }

  res.json({
    ok: true,
    message: "Reconnect request accepted"
  });

  loginAngelOne();
});

// Real orders are permanently disabled.
app.post("/api/order", (req, res) => {
  res.status(403).json({
    ok: false,
    error: "Real orders are disabled in this application."
  });
});

// No Paper Trading APIs are provided in V19.

app.get("/api/paper", (req, res) => {
  res.status(404).json({
    error: "Paper Trading has been removed from V19."
  });
});

app.use((error, req, res, next) => {
  console.error("[SERVER ERROR]", error.message);

  if (res.headersSent) return next(error);

  res.status(500).json({
    error: "Internal server error"
  });
});

app.listen(PORT, () => {
  console.log(
    `AARADHYA TRADING BOT ${VERSION} running on ${PORT}`
  );
  console.log("LIVE MARKET DATA MONITOR");
  console.log("REAL ORDERS DISABLED");
  console.log("PAPER TRADING REMOVED");

  loginAngelOne();
});

setInterval(() => {
  if (angelConnected) {
    loadAllHistory();
  }
}, 5 * 60 * 1000);

setInterval(() => {
  broadcast("heartbeat", {
    time: new Date().toISOString(),
    websocket: websocketConnected
  });
}, 20000);
