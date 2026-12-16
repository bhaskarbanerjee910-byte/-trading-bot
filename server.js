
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
const STARTING_BALANCE = 100000;
const TRADE_CAPITAL = 50000;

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
let webSocket = null;

let sessionReady = false;
let socketConnected = false;
let reconnecting = false;

let lastError = null;
let lastConnectionTime = null;
let lastTickAt = null;
let tickCount = 0;

const livePrices = {};
const priceHistory = {};
const sseClients = new Set();

for (const market of Object.keys(MARKETS)) {
  livePrices[market] = {
    market,
    price: null,
    updatedAt: null
  };

  priceHistory[market] = [];
}

// ======================================
// PAPER ACCOUNT
// ======================================

const paper = {
  enabled: false,
  emergencyStop: false,
  balance: STARTING_BALANCE,
  startingBalance: STARTING_BALANCE,
  tradeCapital: TRADE_CAPITAL,
  stopLossPercent: 0.5,
  targetPercent: 1,
  openPositions: {},
  history: []
};

function paperSummary() {
  let unrealized = 0;

  const positions = Object.values(paper.openPositions).map(p => {
    const current = livePrices[p.market]?.price;

    let pnl = 0;

    if (Number.isFinite(current)) {
      pnl = (p.side === "BUY"
        ? current - p.entryPrice
        : p.entryPrice - current) * p.quantity;

      unrealized += pnl;
    }

    return {
      ...p,
      currentPrice: current ?? null,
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

// ======================================
// SSE BROADCAST
// ======================================

function broadcast(event, payload) {
  const message =
    `event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`;

  for (const client of sseClients) {
    try {
      client.write(message);
    } catch (_) {
      sseClients.delete(client);
    }
  }
}

function broadcastAll() {
  broadcast("prices", livePrices);
  broadcast("paper", paperSummary());
}

// ======================================
// PAPER POSITION
// ======================================

function closePaperPosition(market, exitPrice, reason) {
  const p = paper.openPositions[market];

  if (!p || !Number.isFinite(exitPrice)) return null;

  const difference = p.side === "BUY"
    ? exitPrice - p.entryPrice
    : p.entryPrice - exitPrice;

  const pnl = difference * p.quantity;

  paper.balance += p.margin + pnl;

  const closed = {
    ...p,
    exitPrice,
    exitTime: new Date().toISOString(),
    exitReason: reason,
    pnl: Number(pnl.toFixed(2)),
    status: "CLOSED"
  };

  paper.history.unshift(closed);
  paper.history = paper.history.slice(0, 200);

  delete paper.openPositions[market];

  console.log("PAPER CLOSED:", market, reason, pnl);

  return closed;
}

function managePaperPosition(market, price) {
  const p = paper.openPositions[market];

  if (!p || !Number.isFinite(price)) return;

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

function openPaperPosition(market, side, price) {
  if (!paper.enabled || paper.emergencyStop) {
    throw new Error("Paper Trading is OFF.");
  }

  if (!MARKETS[market]) {
    throw new Error("Invalid market.");
  }

  if (!["BUY", "SELL"].includes(side)) {
    throw new Error("Invalid side.");
  }

  if (!Number.isFinite(price) || price <= 0) {
    throw new Error("Live price unavailable.");
  }

  if (paper.openPositions[market]) {
    throw new Error("Position already exists.");
  }

  const quantity = Math.floor(paper.tradeCapital / price);

  if (quantity < 1) {
    throw new Error("Insufficient virtual capital.");
  }

  const margin = quantity * price;

  if (paper.balance < margin) {
    throw new Error("Insufficient virtual balance.");
  }

  const sl = paper.stopLossPercent / 100;
  const tp = paper.targetPercent / 100;

  const stopLoss = side === "BUY"
    ? price * (1 - sl)
    : price * (1 + sl);

  const target = side === "BUY"
    ? price * (1 + tp)
    : price * (1 - tp);

  paper.balance -= margin;

  paper.openPositions[market] = {
    id: crypto.randomUUID(),
    market,
    marketName: MARKETS[market].name,
    side,
    entryPrice: price,
    quantity,
    margin,
    stopLoss: Number(stopLoss.toFixed(2)),
    target: Number(target.toFixed(2)),
    entryTime: new Date().toISOString(),
    status: "OPEN",
    mode: "VIRTUAL"
  };

  console.log("MANUAL PAPER POSITION:", market, side);

  return paper.openPositions[market];
}

// ======================================
// PRICE NORMALIZATION
// ======================================

function normalizePrice(value) {
  const n = Number(value);

  if (!Number.isFinite(n) || n <= 0) return null;

  // SmartAPI LTP is generally supplied in paise.
  return n > 100000 ? n / 100 : n;
}

function extractPrice(data) {
  if (!data) return null;

  if (Array.isArray(data)) {
    for (const item of data) {
      const result = extractPrice(item);
      if (result !== null) return result;
    }
    return null;
  }

  if (typeof data !== "object") return null;

  const fields = [
    data.last_traded_price,
    data.lastTradedPrice,
    data.ltp,
    data.LTP,
    data.close
  ];

  for (const value of fields) {
    const result = normalizePrice(value);
    if (result !== null) return result;
  }

  return data.data ? extractPrice(data.data) : null;
}

function extractToken(data) {
  if (!data || typeof data !== "object") return "";

  const raw =
    data.token ??
    data.symbolToken ??
    data.symbol_token ??
    data.data?.token ??
    "";

  return String(raw).split("|").pop();
}

function updateLivePrice(market, price) {
  if (!MARKETS[market] || !Number.isFinite(price)) return;

  const now = new Date().toISOString();

  livePrices[market] = {
    market,
    price,
    updatedAt: now
  };

  priceHistory[market].push({
    time: Date.now(),
    price
  });

  if (priceHistory[market].length > 500) {
    priceHistory[market].shift();
  }

  lastTickAt = now;
  tickCount++;

  managePaperPosition(market, price);

  broadcast("price", livePrices[market]);
  broadcast("prices", livePrices);
  broadcast("paper", paperSummary());
}

// ======================================
// WEBSOCKET
// ======================================

function closeSocket() {
  socketConnected = false;

  if (webSocket) {
    try {
      webSocket.close();
    } catch (_) {}

    webSocket = null;
  }
}

function connectMarketSocket(credentials) {
  closeSocket();

  webSocket = new WebSocketV2({
    clientcode: credentials.clientId,
    jwttoken: credentials.jwtToken,
    apikey: credentials.apiKey,
    feedtype: credentials.feedToken
  });

  webSocket.on("tick", data => {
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
      console.error("Tick processing:", error.message);
    }
  });

  webSocket.on("error", error => {
    socketConnected = false;
    lastError = error?.message || String(error);

    console.error("WebSocket error:", lastError);
  });

  webSocket.on("close", () => {
    socketConnected = false;
    console.log("WebSocket closed.");
  });

  return webSocket.connect().then(() => {
    socketConnected = true;
    lastError = null;

    console.log("WebSocket handshake successful.");

    for (const market of Object.values(MARKETS)) {
      const request = {
        correlationID: `aaradhya-${market.token}`,
        action: 1,
        mode: 1,
        exchangeType: market.exchangeType,
        tokens: [market.token]
      };

      webSocket.fetchData(request);

      console.log("LTP subscription requested:", market.name);
    }
  });
}

// ======================================
// ANGEL ONE LOGIN
// ======================================

async function loginAngelOne() {
  const apiKey = process.env.ANGEL_API_KEY;

  const clientId =
    process.env.ANGEL_CLIENT_ID ||
    process.env.ANGEL_CLIENT_CODE;

  const password =
    process.env.ANGEL_PASSWORD ||
    process.env.ANGEL_PIN;

  const totpSecret = process.env.ANGEL_TOTP_SECRET;

  if (!apiKey || !clientId || !password || !totpSecret) {
    throw new Error("Angel One environment variables missing.");
  }

  closeSocket();

  sessionReady = false;

  smartApi = new SmartAPI({ api_key: apiKey });

  const totp = authenticator.generate(totpSecret);

  const response = await smartApi.generateSession(
    clientId,
    password,
    totp
  );

  if (
    !response ||
    response.status !== true ||
    !response.data
  ) {
    throw new Error(
      response?.message || "Angel One login failed."
    );
  }

  const jwtToken = response.data.jwtToken;

  const feedToken =
    response.data.feedToken ||
    smartApi.feedToken ||
    smartApi.feed_token;

  if (!jwtToken || !feedToken) {
    throw new Error("JWT or Feed Token missing.");
  }

  sessionReady = true;
  lastConnectionTime = new Date().toISOString();
  lastError = null;

  console.log("Angel One session ready.");

  await connectMarketSocket({
    clientId,
    apiKey,
    jwtToken,
    feedToken
  });

  return true;
}

// ======================================
// CANDLE DATA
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

  for (const item of parts) {
    p[item.type] = item.value;
  }

  return `${p.year}-${p.month}-${p.day} ${p.hour}:${p.minute}`;
}

async function getCandles(market, interval) {
  if (!MARKETS[market]) {
    throw new Error("Invalid market.");
  }

  if (!sessionReady || !smartApi) {
    throw new Error("Angel One session not ready.");
  }

  const key = `${market}_${interval}`;

  if (
    candleCache[key] &&
    Date.now() - candleCache[key].time < 55000
  ) {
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
    const from = new Date(
      now.getTime() - 5 * 24 * 60 * 60 * 1000
    );

    const params = {
      exchange: MARKETS[market].exchange,
      symboltoken: MARKETS[market].token,
      interval,
      fromdate: formatDateIST(from),
      todate: formatDateIST(now)
    };

    const response = await smartApi.getCandleData(params);

    if (!response || response.status !== true) {
      if (
        response?.errorcode === "AG8001" ||
        response?.statusCode === 403
      ) {
        candleCooldown[market] = Date.now() + 300000;
      }

      throw new Error(
        response?.message || "Candle API request failed."
      );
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
// HEALTH AND STATUS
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
      socketConnected &&
      tickAge !== null &&
      tickAge < 30000,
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

app.get("/api/markets", (req, res) => {
  res.json(MARKETS);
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

  res.write(
    `event: connected\ndata: ${JSON.stringify({
      connected: true,
      time: new Date().toISOString()
    })}\n\n`
  );

  res.write(
    `event: prices\ndata: ${JSON.stringify(livePrices)}\n\n`
  );

  res.write(
    `event: paper\ndata: ${JSON.stringify(paperSummary())}\n\n`
  );

  req.on("close", () => {
    sseClients.delete(res);
  });
});

// SSE heartbeat
setInterval(() => {
  for (const client of sseClients) {
    try {
      client.write(": heartbeat\n\n");
    } catch (_) {
      sseClients.delete(client);
    }
  }
}, 20000);

// ======================================
// CANDLES API
// ======================================

app.get("/api/candles", async (req, res) => {
  try {
    const market = String(
      req.query.market || "NIFTY"
    ).toUpperCase();

    const interval = String(
      req.query.interval || "ONE_MINUTE"
    ).toUpperCase();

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
      return res.status(400).json({
        error: "Invalid interval."
      });
    }

    const candles = await getCandles(market, interval);

    res.json({ market, interval, candles });

  } catch (error) {
    res.status(503).json({ error: error.message });
  }
});

// ======================================
// PAPER STATUS
// ======================================

app.get("/api/paper/status", (req, res) => {
  res.json(paperSummary());
});

// ======================================
// PAPER START / STOP
// ======================================

app.post("/api/paper/start", (req, res) => {
  if (paper.emergencyStop) {
    return res.status(403).json({
      error: "Reset Emergency Stop first."
    });
  }

  paper.enabled = true;

  broadcast("paper", paperSummary());

  res.json({
    ok: true,
    paper: paperSummary()
  });
});

app.post("/api/paper/stop", (req, res) => {
  paper.enabled = false;

  broadcast("paper", paperSummary());

  res.json({
    ok: true,
    paper: paperSummary()
  });
});

// ======================================
// MANUAL PAPER OPEN
// NO AUTOMATIC SIGNAL TRADING
// ======================================

app.post("/api/paper/open", (req, res) => {
  try {
    const market = String(req.body.market || "").toUpperCase();
    const side = String(req.body.side || "").toUpperCase();

    const price = livePrices[market]?.price;

    if (!Number.isFinite(price)) {
      return res.status(503).json({
        error: "Live price unavailable."
      });
    }

    const position = openPaperPosition(market, side, price);

    broadcast("paper", paperSummary());

    res.json({
      ok: true,
      position,
      paper: paperSummary()
    });

  } catch (error) {
    res.status(400).json({ error: error.message });
  }
});

// Block old automatic signal endpoint.
app.post("/api/paper/signal", (req, res) => {
  res.status(403).json({
    ok: false,
    message: "Automatic signal trading is disabled."
  });
});

// ======================================
// MANUAL CLOSE
// ======================================

app.post("/api/paper/close", (req, res) => {
  const market = String(req.body.market || "").toUpperCase();

  if (!MARKETS[market]) {
    return res.status(400).json({ error: "Invalid market." });
  }

  const price = livePrices[market]?.price;

  if (!Number.isFinite(price)) {
    return res.status(503).json({
      error: "Live price unavailable."
    });
  }

  const closed = closePaperPosition(
    market,
    price,
    "MANUAL VIRTUAL CLOSE"
  );

  broadcast("paper", paperSummary());

  res.json({
    ok: Boolean(closed),
    closed,
    paper: paperSummary()
  });
});

// ======================================
// EMERGENCY STOP
// ======================================

app.post("/api/paper/emergency-stop", (req, res) => {
  paper.enabled = false;
  paper.emergencyStop = true;

  for (const market of Object.keys(paper.openPositions)) {
    const price = livePrices[market]?.price;

    if (Number.isFinite(price)) {
      closePaperPosition(market, price, "EMERGENCY STOP");
    }
  }

  broadcast("paper", paperSummary());

  res.json({
    ok: true,
    paper: paperSummary()
  });
});

app.post("/api/paper/reset-emergency", (req, res) => {
  paper.emergencyStop = false;

  broadcast("paper", paperSummary());

  res.json({
    ok: true,
    paper: paperSummary()
  });
});

// ======================================
// PAPER SETTINGS
// ======================================

app.post("/api/paper/settings", (req, res) => {
  const sl = Number(req.body.stopLossPercent);
  const target = Number(req.body.targetPercent);

  if (
    !Number.isFinite(sl) ||
    !Number.isFinite(target) ||
    sl < 0.1 || sl > 5 ||
    target < 0.1 || target > 10
  ) {
    return res.status(400).json({
      error: "Invalid risk settings."
    });
  }

  paper.stopLossPercent = sl;
  paper.targetPercent = target;

  broadcast("paper", paperSummary());

  res.json({
    ok: true,
    paper: paperSummary()
  });
});

// ======================================
// RECONNECT
// ======================================

app.post("/api/reconnect", async (req, res) => {
  if (reconnecting) {
    return res.status(409).json({
      error: "Reconnect already running."
    });
  }

  reconnecting = true;

  try {
    await loginAngelOne();

    res.json({
      ok: true,
      message: "WebSocket reconnect requested."
    });

  } catch (error) {
    sessionReady = false;
    socketConnected = false;
    lastError = error.message;

    res.status(503).json({
      ok: false,
      error: error.message
    });

  } finally {
    reconnecting = false;
  }
});

// ======================================
// REAL ORDERS PERMANENTLY BLOCKED
// ======================================

app.use("/api/order", (req, res) => {
  res.status(403).json({
    ok: false,
    realOrdersEnabled: false,
    message: "Real-money orders disabled."
  });
});

// ======================================
// FRONTEND FALLBACK
// ======================================

app.get(/.*/, (req, res) => {
  res.sendFile(
    path.join(__dirname, "public", "index.html")
  );
});

// ======================================
// START SERVER
// ======================================

const server = app.listen(PORT, () => {
  console.log(
    `AARADHYA TRADING BOT running on ${PORT}`
  );

  loginAngelOne().catch(error => {
    sessionReady = false;
    socketConnected = false;
    lastError = error.message;

    console.error("Angel One startup:", error.message);
  });
});

// ======================================
// SHUTDOWN
// ======================================

function shutdown() {
  console.log("Server shutting down.");

  paper.enabled = false;

  closeSocket();

  server.close(() => process.exit(0));
}

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
