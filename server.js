
require("dotenv").config();

const express = require("express");
const path = require("path");
const crypto = require("crypto");
const { SmartAPI, WebSocketV2 } = require("smartapi-javascript");
const { authenticator } = require("otplib");

const app = express();
app.use(express.json({ limit: "100kb" }));
app.use(express.static(path.join(__dirname, "public")));

const PORT = Number(process.env.PORT) || 3000;
const REAL_ORDERS_ENABLED = false;

const MARKETS = {
  NIFTY: { name: "NIFTY 50", exchange: "NSE", exchangeType: 1, token: "99926000" },
  BANKNIFTY: { name: "BANK NIFTY", exchange: "NSE", exchangeType: 1, token: "99926009" },
  SENSEX: { name: "SENSEX", exchange: "BSE", exchangeType: 3, token: "99919000" }
};

let smartApi = null;
let webSocket = null;
let sessionReady = false;
let socketConnected = false;
let reconnecting = false;
let lastError = null;
let lastConnectionTime = null;
let lastTickAt = null;
let tickCount = 0;

const livePrices = {};
const sseClients = new Set();

for (const key of Object.keys(MARKETS)) {
  livePrices[key] = {
    market: key,
    price: null,
    updatedAt: null
  };
}

const paper = {
  enabled: false,
  emergencyStop: false,
  balance: 100000,
  startingBalance: 100000,
  tradeCapital: 50000,
  stopLossPercent: 0.5,
  targetPercent: 1,
  openPositions: {},
  history: []
};

function broadcast(name, data) {
  const message = `event: ${name}\ndata: ${JSON.stringify(data)}\n\n`;

  for (const client of sseClients) {
    try {
      client.write(message);
    } catch {
      sseClients.delete(client);
    }
  }
}

function paperSummary() {
  let unrealized = 0;

  const positions = Object.values(paper.openPositions).map(p => {
    const current = livePrices[p.market].price;
    let pnl = 0;

    if (Number.isFinite(current)) {
      pnl = (p.side === "BUY"
        ? current - p.entryPrice
        : p.entryPrice - current) * p.quantity;

      unrealized += pnl;
    }

    return {
      ...p,
      currentPrice: current,
      pnl: Number(pnl.toFixed(2))
    };
  });

  const realized = paper.history.reduce(
    (sum, t) => sum + Number(t.pnl || 0), 0
  );

  return {
    enabled: paper.enabled,
    emergencyStop: paper.emergencyStop,
    balance: Number(paper.balance.toFixed(2)),
    startingBalance: paper.startingBalance,
    tradeCapital: paper.tradeCapital,
    realizedPnl: Number(realized.toFixed(2)),
    unrealizedPnl: Number(unrealized.toFixed(2)),
    totalPnl: Number((realized + unrealized).toFixed(2)),
    positions,
    openPositions: positions,
    history: paper.history.slice(0, 100),
    stopLossPercent: paper.stopLossPercent,
    targetPercent: paper.targetPercent,
    realOrdersEnabled: false
  };
}

function normalizePrice(value) {
  const n = Number(value);
  if (!Number.isFinite(n) || n <= 0) return null;
  return n > 100000 ? n / 100 : n;
}

function extractPrice(data) {
  if (!data) return null;

  if (Array.isArray(data)) {
    for (const item of data) {
      const p = extractPrice(item);
      if (p !== null) return p;
    }
    return null;
  }

  if (typeof data !== "object") return null;

  for (const key of [
    "last_traded_price",
    "lastTradedPrice",
    "ltp",
    "LTP",
    "close"
  ]) {
    const p = normalizePrice(data[key]);
    if (p !== null) return p;
  }

  return data.data ? extractPrice(data.data) : null;
}

function extractToken(data) {
  if (!data || typeof data !== "object") return "";

  const token =
    data.token ??
    data.symbolToken ??
    data.symbol_token ??
    data.data?.token ??
    "";

  return String(token).split("|").pop();
}

function closePaperPosition(market, price, reason) {
  const p = paper.openPositions[market];

  if (!p || !Number.isFinite(price)) return null;

  const difference = p.side === "BUY"
    ? price - p.entryPrice
    : p.entryPrice - price;

  const pnl = difference * p.quantity;

  paper.balance += p.margin + pnl;

  const closed = {
    ...p,
    exitPrice: price,
    exitTime: new Date().toISOString(),
    exitReason: reason,
    pnl: Number(pnl.toFixed(2)),
    status: "CLOSED"
  };

  paper.history.unshift(closed);
  paper.history = paper.history.slice(0, 200);

  delete paper.openPositions[market];

  console.log("PAPER CLOSED", market, reason, pnl);

  return closed;
}

function managePaperPosition(market, price) {
  const p = paper.openPositions[market];
  if (!p) return;

  if (p.side === "BUY") {
    if (price <= p.stopLoss) {
      closePaperPosition(market, price, "STOP LOSS");
    } else if (price >= p.target) {
      closePaperPosition(market, price, "TARGET");
    }
  } else {
    if (price >= p.stopLoss) {
      closePaperPosition(market, price, "STOP LOSS");
    } else if (price <= p.target) {
      closePaperPosition(market, price, "TARGET");
    }
  }
}

function updateLivePrice(market, price) {
  if (!MARKETS[market] || !Number.isFinite(price)) return;

  const now = new Date().toISOString();

  livePrices[market] = {
    market,
    price,
    updatedAt: now
  };

  lastTickAt = now;
  tickCount++;

  managePaperPosition(market, price);

  broadcast("price", livePrices[market]);
  broadcast("prices", livePrices);
  broadcast("paper", paperSummary());
}

function openPaperPosition(market, side) {
  if (!paper.enabled || paper.emergencyStop) {
    throw new Error("Start Paper Demo first.");
  }

  if (!MARKETS[market]) throw new Error("Invalid market.");
  if (!["BUY", "SELL"].includes(side)) throw new Error("Invalid side.");
  if (paper.openPositions[market]) throw new Error("Position already exists.");

  const price = livePrices[market].price;

  if (!Number.isFinite(price)) {
    throw new Error("Live price unavailable.");
  }

  const quantity = Math.floor(paper.tradeCapital / price);
  const margin = quantity * price;

  if (quantity < 1 || paper.balance < margin) {
    throw new Error("Insufficient virtual balance.");
  }

  const sl = paper.stopLossPercent / 100;
  const tp = paper.targetPercent / 100;

  const position = {
    id: crypto.randomUUID(),
    market,
    marketName: MARKETS[market].name,
    side,
    entryPrice: price,
    quantity,
    margin,
    stopLoss: Number((
      side === "BUY" ? price * (1 - sl) : price * (1 + sl)
    ).toFixed(2)),
    target: Number((
      side === "BUY" ? price * (1 + tp) : price * (1 - tp)
    ).toFixed(2)),
    entryTime: new Date().toISOString(),
    status: "OPEN",
    mode: "VIRTUAL"
  };

  paper.balance -= margin;
  paper.openPositions[market] = position;

  return position;
}

// ======================================
// ANGEL ONE LOGIN
// ======================================

function closeSocket() {
  socketConnected = false;

  if (webSocket) {
    try {
      webSocket.close();
    } catch {}

    webSocket = null;
  }
}

async function loginAngelOne() {
  const apiKey = process.env.ANGEL_API_KEY;
  const clientId =
    process.env.ANGEL_CLIENT_ID ||
    process.env.ANGEL_CLIENT_CODE;
  const password =
    process.env.ANGEL_PASSWORD ||
    process.env.ANGEL_PIN;
  const secret = process.env.ANGEL_TOTP_SECRET;

  if (!apiKey || !clientId || !password || !secret) {
    throw new Error("Angel One environment variables missing.");
  }

  closeSocket();
  sessionReady = false;

  smartApi = new SmartAPI({ api_key: apiKey });

  const totp = authenticator.generate(secret);

  const login = await smartApi.generateSession(
    clientId,
    password,
    totp
  );

  if (!login || login.status !== true || !login.data) {
    throw new Error(login?.message || "Angel One login failed.");
  }

  const jwtToken = login.data.jwtToken;
  let feedToken =
    login.data.feedToken ||
    smartApi.feedToken ||
    smartApi.feed_token;

  if (!feedToken && login.data.refreshToken &&
      typeof smartApi.generateToken === "function") {
    const tokenResult = await smartApi.generateToken(
      login.data.refreshToken
    );

    feedToken =
      tokenResult?.data?.feedToken ||
      smartApi.feedToken ||
      smartApi.feed_token;
  }

  if (!jwtToken || !feedToken) {
    throw new Error("JWT or Feed Token missing.");
  }

  sessionReady = true;
  lastConnectionTime = new Date().toISOString();
  lastError = null;

  await connectMarketSocket({
    clientId,
    apiKey,
    jwtToken,
    feedToken
  });

  return true;
}

// ======================================
// WEBSOCKET V2
// ======================================

async function connectMarketSocket(credentials) {
  closeSocket();

  const ws = new WebSocketV2({
    clientcode: credentials.clientId,
    jwttoken: credentials.jwtToken,
    apikey: credentials.apiKey,
    feedtype: credentials.feedToken
  });

  webSocket = ws;

  ws.on("tick", data => {
    try {
      const packets = Array.isArray(data) ? data : [data];

      for (const packet of packets) {
        const token = extractToken(packet);

        const market = Object.keys(MARKETS).find(
          key => MARKETS[key].token === token
        );

        if (!market) continue;

        const price = extractPrice(packet);

        if (price !== null) {
          updateLivePrice(market, price);
        }
      }
    } catch (error) {
      console.error("Tick error:", error.message);
    }
  });

  ws.on("error", error => {
    socketConnected = false;
    lastError = error?.message || String(error);
    console.error("WebSocket error:", lastError);
  });

  ws.on("close", () => {
    socketConnected = false;
    console.log("WebSocket closed.");
  });

  await ws.connect();

  if (webSocket !== ws) return;

  socketConnected = true;
  lastError = null;

  for (const market of Object.values(MARKETS)) {
    try {
      ws.fetchData({
        correlationID: `aaradhya-${market.token}`,
        action: 1,
        mode: 1,
        exchangeType: market.exchangeType,
        tokens: [market.token]
      });

      console.log("LTP subscription:", market.name);
    } catch (error) {
      console.error("Subscription error:", error.message);
    }
  }
}

// ======================================
// CANDLE API
// ======================================

const candleCache = {};
const candleCooldown = {};
let candleQueue = Promise.resolve();
let lastCandleRequest = 0;

function formatDateIST(date) {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23"
  }).formatToParts(date);

  const p = {};
  for (const x of parts) p[x.type] = x.value;

  return `${p.year}-${p.month}-${p.day} ${p.hour}:${p.minute}`;
}

async function getCandles(market, interval) {
  if (!MARKETS[market]) throw new Error("Invalid market.");
  if (!sessionReady || !smartApi) throw new Error("Angel One session not ready.");

  const key = `${market}_${interval}`;

  if (candleCache[key] &&
      Date.now() - candleCache[key].time < 55000) {
    return candleCache[key].data;
  }

  if (candleCooldown[market] > Date.now()) {
    throw new Error("Candle API cooling down.");
  }

  const task = async () => {
    const wait = Math.max(
      0,
      400 - (Date.now() - lastCandleRequest)
    );

    if (wait) {
      await new Promise(resolve => setTimeout(resolve, wait));
    }

    lastCandleRequest = Date.now();

    const now = new Date();
    const from = new Date(now.getTime() - 5 * 86400000);

    const response = await smartApi.getCandleData({
      exchange: MARKETS[market].exchange,
      symboltoken: MARKETS[market].token,
      interval,
      fromdate: formatDateIST(from),
      todate: formatDateIST(now)
    });

    if (!response || response.status !== true) {
      if (response?.statusCode === 403 ||
          response?.errorcode === "AG8001") {
        candleCooldown[market] = Date.now() + 300000;
      }

      throw new Error(response?.message || "Candle API failed.");
    }

    const rows = Array.isArray(response.data)
      ? response.data
      : [];

    candleCache[key] = {
      time: Date.now(),
      data: rows
    };

    return rows;
  };

  const result = candleQueue.then(task);
  candleQueue = result.catch(() => {});

  return result;
}

// ======================================
// API ROUTES
// ======================================

app.get("/api/health", (req, res) => {
  res.json({
    ok: true,
    app: "AARADHYA TRADING BOT",
    mode: "PAPER_ONLY",
    realOrdersEnabled: false,
    time: new Date().toISOString()
  });
});

app.get("/api/status", (req, res) => {
  const tickAge = lastTickAt
    ? Date.now() - Date.parse(lastTickAt)
    : null;

  res.json({
    app: "AARADHYA TRADING BOT",
    sessionReady,
    socketConnected,
    marketFeedHealthy:
      socketConnected && tickAge !== null && tickAge < 30000,
    lastConnectionTime,
    lastTickAt,
    tickAgeMs: tickAge,
    tickCount,
    lastError,
    realOrdersEnabled: false,
    mode: "PAPER_ONLY",
    markets: livePrices
  });
});

app.get("/api/markets", (req, res) => res.json(MARKETS));

app.get("/api/candles", async (req, res) => {
  try {
    const market = String(req.query.market || "NIFTY").toUpperCase();
    const interval = String(req.query.interval || "ONE_MINUTE").toUpperCase();

    const allowed = [
      "ONE_MINUTE",
      "THREE_MINUTE",
      "FIVE_MINUTE",
      "TEN_MINUTE",
      "FIFTEEN_MINUTE",
      "THIRTY_MINUTE",
      "ONE_HOUR"
    ];

    if (!allowed.includes(interval)) {
      return res.status(400).json({ error: "Invalid interval." });
    }

    const candles = await getCandles(market, interval);
    res.json({ market, interval, candles });

  } catch (error) {
    res.status(503).json({ error: error.message });
  }
});

// ======================================
// SERVER SENT EVENTS
// ======================================

app.get("/api/live-stream", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache, no-transform");
  res.setHeader("Connection", "keep-alive");
  res.setHeader("X-Accel-Buffering", "no");

  res.flushHeaders?.();

  sseClients.add(res);

  res.write(`event: connected\ndata: {"connected":true}\n\n`);
  res.write(`event: prices\ndata: ${JSON.stringify(livePrices)}\n\n`);
  res.write(`event: paper\ndata: ${JSON.stringify(paperSummary())}\n\n`);

  req.on("close", () => sseClients.delete(res));
});

setInterval(() => {
  for (const client of sseClients) {
    try {
      client.write(": heartbeat\n\n");
    } catch {
      sseClients.delete(client);
    }
  }
}, 20000);

// ======================================
// PAPER TRADING API
// ======================================

app.get("/api/paper/status", (req, res) => {
  res.json(paperSummary());
});

app.post("/api/paper/start", (req, res) => {
  if (paper.emergencyStop) {
    return res.status(403).json({ error: "Reset Emergency Stop first." });
  }

  paper.enabled = true;
  broadcast("paper", paperSummary());

  res.json({ ok: true, paper: paperSummary() });
});

app.post("/api/paper/stop", (req, res) => {
  paper.enabled = false;
  broadcast("paper", paperSummary());

  res.json({ ok: true, paper: paperSummary() });
});

// Manual positions only.
app.post("/api/paper/open", (req, res) => {
  try {
    const market = String(req.body.market || "").toUpperCase();
    const side = String(req.body.side || "").toUpperCase();

    const position = openPaperPosition(market, side);

    broadcast("paper", paperSummary());

    res.json({ ok: true, position, paper: paperSummary() });

  } catch (error) {
    res.status(400).json({ error: error.message });
  }
});

// Automatic signal trading disabled.
app.post("/api/paper/signal", (req, res) => {
  res.status(403).json({
    ok: false,
    message: "Automatic trading disabled."
  });
});

app.post("/api/paper/close", (req, res) => {
  const market = String(req.body.market || "").toUpperCase();

  if (!MARKETS[market]) {
    return res.status(400).json({ error: "Invalid market." });
  }

  const price = livePrices[market].price;

  if (!Number.isFinite(price)) {
    return res.status(503).json({ error: "Live price unavailable." });
  }

  const closed = closePaperPosition(
    market,
    price,
    "MANUAL VIRTUAL CLOSE"
  );

  broadcast("paper", paperSummary());

  res.json({ ok: Boolean(closed), closed, paper: paperSummary() });
});

app.post("/api/paper/emergency-stop", (req, res) => {
  paper.enabled = false;
  paper.emergencyStop = true;

  for (const market of Object.keys(paper.openPositions)) {
    const price = livePrices[market].price;

    if (Number.isFinite(price)) {
      closePaperPosition(market, price, "EMERGENCY STOP");
    }
  }

  broadcast("paper", paperSummary());
  res.json({ ok: true, paper: paperSummary() });
});

app.post("/api/paper/reset-emergency", (req, res) => {
  paper.emergencyStop = false;
  broadcast("paper", paperSummary());
  res.json({ ok: true, paper: paperSummary() });
});

app.post("/api/paper/settings", (req, res) => {
  const sl = Number(req.body.stopLossPercent);
  const target = Number(req.body.targetPercent);

  if (!Number.isFinite(sl) || !Number.isFinite(target) ||
      sl < 0.1 || sl > 5 || target < 0.1 || target > 10) {
    return res.status(400).json({ error: "Invalid settings." });
  }

  paper.stopLossPercent = sl;
  paper.targetPercent = target;

  broadcast("paper", paperSummary());
  res.json({ ok: true, paper: paperSummary() });
});

// ======================================
// RECONNECT
// ======================================

app.post("/api/reconnect", async (req, res) => {
  if (reconnecting) {
    return res.status(409).json({ error: "Reconnect already running." });
  }

  reconnecting = true;

  try {
    await loginAngelOne();

    res.json({ ok: true, message: "Reconnect successful." });

  } catch (error) {
    sessionReady = false;
    socketConnected = false;
    lastError = error.message;

    res.status(503).json({ ok: false, error: error.message });

  } finally {
    reconnecting = false;
  }
});

// ======================================
// REAL ORDERS BLOCK
// ======================================

app.use("/api/order", (req, res) => {
  res.status(403).json({
    ok: false,
    realOrdersEnabled: REAL_ORDERS_ENABLED,
    message: "Real orders permanently disabled."
  });
});

app.get(/.*/, (req, res) => {
  res.sendFile(path.join(__dirname, "public", "index.html"));
});

// ======================================
// START SERVER
// ======================================

const server = app.listen(PORT, () => {
  console.log("AARADHYA TRADING BOT running on", PORT);

  loginAngelOne().catch(error => {
    sessionReady = false;
    socketConnected = false;
    lastError = error.message;

    console.error("Angel One startup error:", error.message);
  });
});

function shutdown() {
  console.log("Server shutting down.");

  paper.enabled = false;
  closeSocket();

  server.close(() => process.exit(0));
}

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
