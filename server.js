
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

// ==========================================
// AARADHYA TRADING BOT
// LIVE DATA + PAPER SIMULATION ONLY
// REAL ORDERS DISABLED
// ==========================================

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
let lastError = null;
let lastConnectionTime = null;
let lastTickAt = null;
let tickCount = 0;

let reconnecting = false;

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

// ==========================================
// PAPER ACCOUNT
// ==========================================

const paper = {
  enabled: false,
  emergencyStop: false,
  balance: STARTING_BALANCE,
  startingBalance: STARTING_BALANCE,
  tradeCapital: TRADE_CAPITAL,
  stopLossPercent: 0.5,
  targetPercent: 1,
  openPositions: {},
  history: [],
  lastSignal: {}
};

function paperSummary() {
  let unrealized = 0;

  for (const position of Object.values(paper.openPositions)) {
    const current = livePrices[position.market]?.price;

    if (Number.isFinite(current)) {
      const difference =
        position.side === "BUY"
          ? current - position.entryPrice
          : position.entryPrice - current;

      unrealized += difference * position.quantity;
    }
  }

  const realized = paper.history.reduce(
    (sum, trade) => sum + Number(trade.pnl || 0),
    0
  );

  return {
    enabled: paper.enabled,
    emergencyStop: paper.emergencyStop,
    balance: Number(paper.balance.toFixed(2)),
    startingBalance: paper.startingBalance,
    tradeCapital: paper.tradeCapital,
    realizedPnl: Number(realized.toFixed(2)),
    unrealizedPnl: Number(unrealized.toFixed(2)),
    openPositions: Object.values(paper.openPositions),
    history: paper.history.slice(0, 100),
    stopLossPercent: paper.stopLossPercent,
    targetPercent: paper.targetPercent,
    realOrdersEnabled: false
  };
}

function broadcast(eventName, payload) {
  const message =
    `event: ${eventName}\ndata: ${JSON.stringify(payload)}\n\n`;

  for (const client of sseClients) {
    try {
      client.write(message);
    } catch (_) {
      sseClients.delete(client);
    }
  }
}

// ==========================================
// PAPER POSITION MANAGEMENT
// ==========================================

function closePaperPosition(market, exitPrice, reason) {
  const position = paper.openPositions[market];

  if (!position || !Number.isFinite(exitPrice)) {
    return null;
  }

  const difference =
    position.side === "BUY"
      ? exitPrice - position.entryPrice
      : position.entryPrice - exitPrice;

  const pnl = difference * position.quantity;

  paper.balance += position.margin + pnl;

  const closed = {
    ...position,
    exitPrice,
    exitTime: new Date().toISOString(),
    exitReason: reason,
    pnl: Number(pnl.toFixed(2)),
    status: "CLOSED"
  };

  paper.history.unshift(closed);
  paper.history = paper.history.slice(0, 200);

  delete paper.openPositions[market];

  console.log("PAPER POSITION CLOSED:", market, reason);

  return closed;
}

function managePaperPosition(market, price) {
  const position = paper.openPositions[market];

  if (!position || !Number.isFinite(price)) return;

  if (position.side === "BUY") {
    if (price <= position.stopLoss) {
      closePaperPosition(market, price, "STOP LOSS");
    } else if (price >= position.target) {
      closePaperPosition(market, price, "TARGET");
    }
  } else {
    if (price >= position.stopLoss) {
      closePaperPosition(market, price, "STOP LOSS");
    } else if (price <= position.target) {
      closePaperPosition(market, price, "TARGET");
    }
  }
}

function openPaperPosition(market, side, price, signalId) {
  if (!paper.enabled || paper.emergencyStop) return false;
  if (!MARKETS[market]) return false;
  if (!Number.isFinite(price) || price <= 0) return false;
  if (paper.openPositions[market]) return false;
  if (paper.balance < paper.tradeCapital) return false;

  const quantity = Math.floor(paper.tradeCapital / price);

  if (quantity < 1) return false;

  const margin = quantity * price;

  const sl = paper.stopLossPercent / 100;
  const targetRate = paper.targetPercent / 100;

  const stopLoss =
    side === "BUY"
      ? price * (1 - sl)
      : price * (1 + sl);

  const target =
    side === "BUY"
      ? price * (1 + targetRate)
      : price * (1 - targetRate);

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
    signalId,
    status: "OPEN",
    mode: "VIRTUAL"
  };

  console.log("PAPER POSITION OPENED:", market, side);

  return true;
}

// ==========================================
// LIVE PRICE
// ==========================================

function normalizePrice(value) {
  const number = Number(value);

  if (!Number.isFinite(number) || number <= 0) {
    return null;
  }

  // SmartAPI index feed commonly reports price in paise.
  return number > 100000 ? number / 100 : number;
}

function extractPrice(data) {
  if (!data) return null;

  if (Array.isArray(data)) {
    for (const item of data) {
      const result = extractPrice(item);
      if (result !== null) return result;
    }
  }

  if (typeof data === "object") {
    const candidates = [
      data.last_traded_price,
      data.lastTradedPrice,
      data.ltp,
      data.LTP,
      data.close
    ];

    for (const value of candidates) {
      const price = normalizePrice(value);
      if (price !== null) return price;
    }

    if (data.data) {
      return extractPrice(data.data);
    }
  }

  return null;
}

function updateLivePrice(market, price) {
  if (!MARKETS[market]) return;
  if (!Number.isFinite(price) || price <= 0) return;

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

  managePaperPosition(market, price);

  broadcast("price", livePrices[market]);
  broadcast("prices", livePrices);
  broadcast("paper", paperSummary());
}

// ==========================================
// ANGEL ONE LOGIN
// ==========================================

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
    throw new Error("Angel One environment variables are missing.");
  }

  smartApi = new SmartAPI({
    api_key: apiKey
  });

  console.log("Angel One login started.");

  const totp = authenticator.generate(totpSecret);

  const login = await smartApi.generateSession(
    clientId,
    password,
    totp
  );

  if (!login || login.status === false || !login.data) {
    throw new Error(login?.message || "Angel One login failed.");
  }

  const jwtToken = login.data.jwtToken;

  let feedToken =
    login.data.feedToken ||
    smartApi.feedToken ||
    smartApi.feed_token;

  if (!feedToken && login.data.refreshToken &&
      typeof smartApi.generateToken === "function") {
    const tokenResponse = await smartApi.generateToken(
      login.data.refreshToken
    );

    feedToken =
      tokenResponse?.data?.feedToken ||
      smartApi.feedToken ||
      smartApi.feed_token;
  }

  if (!jwtToken) {
    throw new Error("JWT token missing.");
  }

  if (!feedToken) {
    throw new Error("Feed Token missing.");
  }

  sessionReady = true;
  lastError = null;
  lastConnectionTime = new Date().toISOString();

  console.log("Angel One login successful.");
  console.log("Feed Token received.");

  connectMarketSocket({
    clientId,
    apiKey,
    jwtToken,
    feedToken
  });

  return true;
}

// ==========================================
// WEBSOCKET
// ==========================================

function connectMarketSocket(credentials) {
  try {
    if (webSocket) {
      try {
        webSocket.close();
      } catch (_) {}
    }

    socketConnected = false;

    webSocket = new WebSocketV2({
      clientcode: credentials.clientId,
      jwttoken: credentials.jwtToken,
      apikey: credentials.apiKey,
      feedtype: credentials.feedToken
    });

    // Attach event listeners before connecting.
    webSocket.on("tick", data => {
      try {
        tickCount++;
        lastTickAt = new Date().toISOString();

        console.log("MARKET TICK RECEIVED");

        const token = String(
          data?.token ||
          data?.symbolToken ||
          data?.symbol_token ||
          ""
        );

        const market = Object.keys(MARKETS).find(
          key => MARKETS[key].token === token
        );

        if (!market) {
          console.log("Unmatched market token:", token);
          return;
        }

        const price = extractPrice(data);

        if (price === null) {
          console.log("Price not found in tick:", market);
          return;
        }

        console.log("LIVE PRICE:", market, price);

        updateLivePrice(market, price);

      } catch (error) {
        console.error("Tick processing error:", error.message);
      }
    });

    webSocket.on("error", error => {
      socketConnected = false;
      lastError = error?.message || String(error);

      console.error("Market WebSocket error:", lastError);
    });

    webSocket.on("close", () => {
      socketConnected = false;
      console.log("Market WebSocket closed.");
    });

    webSocket.connect()
      .then(() => {
        socketConnected = true;
        lastError = null;

        console.log("WebSocket handshake successful.");

        for (const market of Object.values(MARKETS)) {
          const request = {
            correlationID: `aaradhya-${market.token}`,
            action: 1,
            mode: 2,
            exchangeType: market.exchangeType,
            tokens: [market.token]
          };

          try {
            webSocket.fetchData(request);

            console.log(
              "SUBSCRIPTION REQUEST SENT:",
              market.name
            );
          } catch (error) {
            console.error(
              "Subscription error:",
              market.name,
              error.message
            );
          }
        }
      })
      .catch(error => {
        socketConnected = false;
        lastError = error?.message || String(error);

        console.error("WebSocket connection error:", lastError);
      });

  } catch (error) {
    socketConnected = false;
    lastError = error.message;

    console.error("WebSocket setup error:", error.message);
  }
}

// ==========================================
// CANDLE DATA
// ==========================================

const candleCache = {};
const candleCooldown = {};

let candleQueue = Promise.resolve();
let lastCandleRequest = 0;

function formatDate(date) {
  const pad = number => String(number).padStart(2, "0");

  return (
    `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} ` +
    `${pad(date.getHours())}:${pad(date.getMinutes())}`
  );
}

async function getCandles(market, interval) {
  if (!MARKETS[market]) {
    throw new Error("Invalid market.");
  }

  if (!sessionReady || !smartApi) {
    throw new Error("Angel One session is not ready.");
  }

  const cacheKey = `${market}_${interval}`;
  const cached = candleCache[cacheKey];

  if (cached && Date.now() - cached.time < 55000) {
    return cached.data;
  }

  if (candleCooldown[market] && Date.now() < candleCooldown[market]) {
    throw new Error("Candle API cooling down. Try again later.");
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
    const from = new Date(now.getTime() - 5 * 24 * 60 * 60 * 1000);

    const params = {
      exchange: MARKETS[market].exchange,
      symboltoken: MARKETS[market].token,
      interval,
      fromdate: formatDate(from),
      todate: formatDate(now)
    };

    const response = await smartApi.getCandleData(params);

    if (!response || response.status === false) {
      if (
        response?.errorcode === "AG8001" ||
        response?.statusCode === 403
      ) {
        candleCooldown[market] = Date.now() + 5 * 60 * 1000;
      }

      throw new Error(
        response?.message || "Candle data request failed."
      );
    }

    const rows = response.data || [];

    candleCache[cacheKey] = {
      time: Date.now(),
      data: rows
    };

    return rows;
  };

  const result = candleQueue.then(task);
  candleQueue = result.catch(() => {});

  return result;
}

// ==========================================
// HEALTH
// ==========================================

app.get("/api/health", (req, res) => {
  res.json({
    ok: true,
    app: "AARADHYA TRADING BOT",
    mode: "PAPER_ONLY",
    realOrdersEnabled: false,
    time: new Date().toISOString()
  });
});

// ==========================================
// STATUS
// ==========================================

app.get("/api/status", (req, res) => {
  res.json({
    app: "AARADHYA TRADING BOT",
    sessionReady,
    socketConnected,
    lastConnectionTime,
    lastTickAt,
    tickCount,
    lastError,
    realOrdersEnabled: REAL_ORDERS_ENABLED,
    mode: "PAPER_ONLY",
    markets: livePrices
  });
});

// ==========================================
// MARKETS
// ==========================================

app.get("/api/markets", (req, res) => {
  res.json(MARKETS);
});

// ==========================================
// LIVE STREAM
// ==========================================

app.get("/api/live-stream", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");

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

// ==========================================
// CANDLES API
// ==========================================

app.get("/api/candles", async (req, res) => {
  try {
    const market = String(
      req.query.market || "NIFTY"
    ).toUpperCase();

    const interval = String(
      req.query.interval || "ONE_MINUTE"
    ).toUpperCase();

    const allowedIntervals = [
      "ONE_MINUTE",
      "THREE_MINUTE",
      "FIVE_MINUTE",
      "TEN_MINUTE",
      "FIFTEEN_MINUTE",
      "THIRTY_MINUTE",
      "ONE_HOUR"
    ];

    if (!allowedIntervals.includes(interval)) {
      return res.status(400).json({
        error: "Invalid candle interval."
      });
    }

    const candles = await getCandles(market, interval);

    res.json({
      market,
      interval,
      candles
    });

  } catch (error) {
    res.status(500).json({
      error: error.message
    });
  }
});

// ==========================================
// PAPER STATUS
// ==========================================

app.get("/api/paper/status", (req, res) => {
  res.json(paperSummary());
});

// ==========================================
// PAPER START
// ==========================================

app.post("/api/paper/start", (req, res) => {
  paper.enabled = true;
  paper.emergencyStop = false;

  broadcast("paper", paperSummary());

  res.json({
    ok: true,
    message: "Virtual demo enabled.",
    paper: paperSummary()
  });
});

// ==========================================
// PAPER STOP
// ==========================================

app.post("/api/paper/stop", (req, res) => {
  paper.enabled = false;

  broadcast("paper", paperSummary());

  res.json({
    ok: true,
    message: "Virtual demo stopped.",
    paper: paperSummary()
  });
});

// ==========================================
// EMERGENCY STOP
// ==========================================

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
    message: "Emergency stop activated.",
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

// ==========================================
// PAPER SIGNAL
// ==========================================

app.post("/api/paper/signal", (req, res) => {
  const market = String(req.body.market || "").toUpperCase();
  const side = String(req.body.side || "").toUpperCase();
  const signalId = String(req.body.signalId || "");

  if (!MARKETS[market]) {
    return res.status(400).json({
      error: "Invalid market."
    });
  }

  if (!["BUY", "SELL"].includes(side)) {
    return res.status(400).json({
      error: "Invalid signal."
    });
  }

  if (!signalId || signalId.length > 100) {
    return res.status(400).json({
      error: "Invalid signal ID."
    });
  }

  if (paper.lastSignal[market] === signalId) {
    return res.json({
      ok: true,
      message: "Duplicate signal ignored.",
      paper: paperSummary()
    });
  }

  paper.lastSignal[market] = signalId;

  if (!paper.enabled || paper.emergencyStop) {
    return res.json({
      ok: false,
      message: "Virtual demo is OFF.",
      paper: paperSummary()
    });
  }

  const price = livePrices[market]?.price;

  if (!Number.isFinite(price)) {
    return res.status(503).json({
      error: "Waiting for live price."
    });
  }

  if (paper.openPositions[market]) {
    return res.json({
      ok: false,
      message: "Virtual position already exists.",
      paper: paperSummary()
    });
  }

  const opened = openPaperPosition(
    market,
    side,
    price,
    signalId
  );

  broadcast("paper", paperSummary());

  res.json({
    ok: opened,
    message: opened
      ? "Virtual position opened."
      : "Virtual position not opened.",
    paper: paperSummary()
  });
});

// ==========================================
// MANUAL VIRTUAL CLOSE
// ==========================================

app.post("/api/paper/close", (req, res) => {
  const market = String(req.body.market || "").toUpperCase();

  if (!MARKETS[market]) {
    return res.status(400).json({
      error: "Invalid market."
    });
  }

  const price = livePrices[market]?.price;

  if (!Number.isFinite(price)) {
    return res.status(503).json({
      error: "No live price available."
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

// ==========================================
// PAPER SETTINGS
// ==========================================

app.post("/api/paper/settings", (req, res) => {
  const sl = Number(req.body.stopLossPercent);
  const target = Number(req.body.targetPercent);

  if (
    !Number.isFinite(sl) ||
    !Number.isFinite(target) ||
    sl < 0.1 ||
    sl > 5 ||
    target < 0.1 ||
    target > 10
  ) {
    return res.status(400).json({
      error: "Invalid demo settings."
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

// ==========================================
// RECONNECT
// ==========================================

app.post("/api/reconnect", async (req, res) => {
  if (reconnecting) {
    return res.status(409).json({
      error: "Reconnect already in progress."
    });
  }

  reconnecting = true;

  try {
    socketConnected = false;
    sessionReady = false;

    await loginAngelOne();

    res.json({
      ok: true,
      message: "Reconnect started."
    });

  } catch (error) {
    lastError = error.message;

    res.status(500).json({
      ok: false,
      error: error.message
    });

  } finally {
    reconnecting = false;
  }
});

// ==========================================
// BLOCK ALL REAL ORDERS
// ==========================================

app.use("/api/order", (req, res) => {
  res.status(403).json({
    ok: false,
    realOrdersEnabled: false,
    message: "Real-money orders are permanently disabled."
  });
});

// ==========================================
// FRONTEND
// ==========================================

app.get("*", (req, res) => {
  res.sendFile(
    path.join(__dirname, "public", "index.html")
  );
});

// ==========================================
// SERVER START
// ==========================================

const server = app.listen(PORT, () => {
  console.log(
    `AARADHYA TRADING BOT running on port ${PORT}`
  );

  loginAngelOne().catch(error => {
    sessionReady = false;
    socketConnected = false;
    lastError = error.message;

    console.error("Angel One startup error:", error.message);
  });
});

// ==========================================
// SHUTDOWN
// ==========================================

function shutdown() {
  console.log("Shutting down...");

  paper.enabled = false;

  try {
    if (webSocket) webSocket.close();
  } catch (_) {}

  server.close(() => {
    process.exit(0);
  });
}

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
