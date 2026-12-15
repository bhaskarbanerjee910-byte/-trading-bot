
require("dotenv").config();

const express = require("express");
const path = require("path");
const { SmartAPI, WebSocketV2 } = require("smartapi-javascript");
const { authenticator } = require("otplib");

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

const PORT = process.env.PORT || 3000;

const MARKETS = {
  NIFTY: {
    name: "NIFTY 50",
    exchange: "NSE",
    exchangeType: 1,
    token: "99926000"
  },
  BANKNIFTY: {
    name: "BANKNIFTY",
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

const INTERVALS = [
  "ONE_MINUTE",
  "FIVE_MINUTE"
];

const CACHE_TTL = 55000;
const REQUEST_GAP = 60000;
const COOLDOWN_403 = 300000;

let smartApi = null;
let webSocket = null;

let angelStatus = "CONNECTING";
let wsStatus = "DISCONNECTED";
let lastError = null;
let sessionExpiresAt = null;

let loginInProgress = false;
let wsConnecting = false;
let lastLoginAttempt = 0;
let reconnectTimer = null;
let socketGeneration = 0;

let lastHistoricalRequestAt = 0;
let historicalBlockedUntil = 0;
let historicalQueue = Promise.resolve();

const candleCache = new Map();
const candleInflight = new Map();
const quoteCache = {};
const sseClients = new Set();

for (const [key, m] of Object.entries(MARKETS)) {
  quoteCache[key] = {
    name: m.name,
    exchange: m.exchange,
    token: m.token,
    ltp: null,
    close: null,
    netChange: null,
    percentChange: null,
    updatedAt: null
  };
}

function env(...keys) {
  for (const key of keys) {
    if (process.env[key]?.trim()) {
      return process.env[key].trim();
    }
  }
  return "";
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function formatIST(date) {
  const p = new Intl.DateTimeFormat("en-GB", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23"
  }).formatToParts(date);

  const o = {};
  p.forEach(x => o[x.type] = x.value);

  return `${o.year}-${o.month}-${o.day} ${o.hour}:${o.minute}`;
}

function errorInfo(error) {
  const status = Number(
    error?.statusCode ??
    error?.status ??
    error?.response?.status ??
    error?.response?.statusCode ??
    error?.cause?.statusCode ??
    0
  );

  return {
    status,
    message:
      error?.message ||
      error?.response?.data?.message ||
      "Angel One API error",
    code:
      error?.errorcode ||
      error?.errorCode ||
      error?.response?.data?.errorcode ||
      null
  };
}

function sendSSE(event, data) {
  const msg = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;

  for (const client of sseClients) {
    try {
      client.write(msg);
    } catch (_) {
      sseClients.delete(client);
    }
  }
}

function updateQuote(tick) {
  if (!tick) return;

  const token = String(tick.token || "").trim();

  const entry = Object.entries(MARKETS).find(
    ([, m]) => m.token === token
  );

  if (!entry) return;

  const [key, m] = entry;

  const raw = Number(tick.last_traded_price);
  if (!Number.isFinite(raw) || raw <= 0) return;

  const ltp = raw / 100;

  let close = quoteCache[key].close;

  if (tick.close_price != null) {
    const value = Number(tick.close_price);
    if (Number.isFinite(value) && value > 0) {
      close = value / 100;
    }
  }

  const change =
    close > 0 ? ltp - close : null;

  quoteCache[key] = {
    name: m.name,
    exchange: m.exchange,
    token: m.token,
    ltp,
    close: close ?? null,
    netChange: change,
    percentChange:
      close > 0 ? change / close * 100 : null,
    updatedAt: new Date().toISOString()
  };

  sendSSE("market", {
    market: key,
    quote: quoteCache[key]
  });
}

function subscribeMarkets(socket) {
  for (const [key, m] of Object.entries(MARKETS)) {
    socket.fetchData({
      correlationID: `v7_${key}`,
      action: 1,
      mode: 2,
      exchangeType: m.exchangeType,
      tokens: [m.token]
    });
  }
}

async function connectWebSocket(session) {
  if (wsConnecting) return;

  wsConnecting = true;
  wsStatus = "CONNECTING";

  const generation = ++socketGeneration;

  try {
    const apiKey = env("ANGEL_API_KEY");
    const clientCode = env("ANGEL_CLIENT_ID", "ANGEL_CLIENT_CODE");

    let feedToken = session.feedToken;

    if (!feedToken) {
      feedToken = await smartApi.getfeedToken();
    }

    if (!apiKey || !clientCode || !session.jwtToken || !feedToken) {
      throw new Error("Missing Angel One WebSocket credentials.");
    }

    if (webSocket) {
      try { webSocket.close(); } catch (_) {}
    }

    const socket = new WebSocketV2({
      jwttoken: session.jwtToken,
      apikey: apiKey,
      clientcode: clientCode,
      feedtype: feedToken
    });

    webSocket = socket;

    socket.on("tick", tick => {
      if (generation !== socketGeneration) return;
      updateQuote(tick);
    });

    socket.on("error", error => {
      console.error("WebSocket error:", error?.message || error);
    });

    const timeout = new Promise((_, reject) => {
      setTimeout(() => reject(new Error("WebSocket timeout")), 15000);
    });

    await Promise.race([socket.connect(), timeout]);

    if (generation !== socketGeneration) {
      try { socket.close(); } catch (_) {}
      return;
    }

    subscribeMarkets(socket);
    wsStatus = "CONNECTED";

    console.log("WebSocket connected.");

  } catch (error) {
    wsStatus = "ERROR";
    lastError = error.message;

    console.error("WebSocket:", error.message);

    throw error;

  } finally {
    wsConnecting = false;
  }
}

async function connectAngelOne(force = false) {
  if (loginInProgress || wsConnecting) return;

  if (!force && Date.now() - lastLoginAttempt < 60000) return;

  loginInProgress = true;
  lastLoginAttempt = Date.now();

  try {
    const apiKey = env("ANGEL_API_KEY");
    const clientCode = env("ANGEL_CLIENT_ID", "ANGEL_CLIENT_CODE");
    const password = env("ANGEL_PASSWORD", "ANGEL_PIN");
    const secret = env("ANGEL_TOTP_SECRET");

    if (!apiKey || !clientCode || !password || !secret) {
      throw new Error("Angel One environment variables missing.");
    }

    angelStatus = "CONNECTING";

    const api = new SmartAPI({
      api_key: apiKey,
      client_code: clientCode
    });

    const totp = authenticator.generate(
      secret.replace(/\s/g, "")
    );

    console.log("Angel One login started.");

    const session = await api.generateSession(
      clientCode,
      password,
      totp
    );

    if (
      !session ||
      session.status !== true ||
      !session.data?.jwtToken
    ) {
      throw new Error(
        session?.message || "Angel One login unsuccessful."
      );
    }

    smartApi = api;

    sessionExpiresAt = new Date(
      Date.now() + 7.5 * 60 * 60 * 1000
    ).toISOString();

    await connectWebSocket(session.data);

    angelStatus = "CONNECTED";
    lastError = null;

    console.log("Angel One connected.");

    sendSSE("status", {
      angelOne: angelStatus,
      websocket: wsStatus
    });

  } catch (error) {
    angelStatus = "CONNECTION_FAILED";
    wsStatus = "ERROR";
    lastError = error.message;

    console.error("Angel login:", lastError);

    sendSSE("status", {
      angelOne: angelStatus,
      websocket: wsStatus,
      error: lastError
    });

  } finally {
    loginInProgress = false;

    if (angelStatus !== "CONNECTED") {
      if (reconnectTimer) clearTimeout(reconnectTimer);

      reconnectTimer = setTimeout(() => {
        reconnectTimer = null;
        connectAngelOne(true);
      }, 30000);
    }
  }
}

function requireConnection(res) {
  if (!smartApi || angelStatus !== "CONNECTED") {
    res.status(503).json({
      success: false,
      error: lastError || "Angel One not connected."
    });
    return false;
  }

  return true;
}

// Global historical request queue.
// Every request waits at least REQUEST_GAP.
// A 403 pauses all historical requests.

function requestHistorical(params) {
  const task = historicalQueue.then(async () => {

    const wait = Math.max(
      0,
      REQUEST_GAP - (Date.now() - lastHistoricalRequestAt)
    );

    if (wait > 0) await sleep(wait);

    if (Date.now() < historicalBlockedUntil) {
      const error = new Error("Historical API cooldown active.");
      error.statusCode = 403;
      throw error;
    }

    lastHistoricalRequestAt = Date.now();

    try {
      return await smartApi.getCandleData(params);
    } catch (error) {
      const info = errorInfo(error);

      if (info.status === 403) {
        historicalBlockedUntil =
          Date.now() + COOLDOWN_403;
      }

      error.statusCode = info.status;
      throw error;
    }
  });

  historicalQueue = task.catch(() => {});
  return task;
}

// Status
app.get("/api/status", (req, res) => {
  res.json({
    status: "online",
    app: "AI Trading Bot Pro V7",
    mode: "PAPER_TRADING",
    angelOne: angelStatus,
    websocket: wsStatus,
    lastError,
    sessionExpiresAt,
    markets: Object.keys(MARKETS),

    historicalAPI: {
      cacheEnabled: true,
      cacheTTLSeconds: CACHE_TTL / 1000,
      requestGapSeconds: REQUEST_GAP / 1000,
      cooldownActive: Date.now() < historicalBlockedUntil,
      retryAfter: Math.max(
        0,
        Math.ceil((historicalBlockedUntil - Date.now()) / 1000)
      )
    },

    realOrdersEnabled: false
  });
});

app.get("/api/health", (req, res) => {
  res.json({
    status: "ok",
    angelOne: angelStatus,
    websocket: wsStatus
  });
});

app.get("/api/markets", (req, res) => {
  res.json({
    success: true,
    markets: quoteCache
  });
});

app.get("/api/live-stream", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");
  res.setHeader("X-Accel-Buffering", "no");

  res.flushHeaders?.();

  sseClients.add(res);

  res.write(`event: snapshot\ndata: ${JSON.stringify({
    markets: quoteCache,
    angelOne: angelStatus,
    websocket: wsStatus
  })}\n\n`);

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

// Historical candles
app.get("/api/candles", async (req, res) => {
  if (!requireConnection(res)) return;

  const market = String(req.query.market || "NIFTY").toUpperCase();
  const interval = String(req.query.interval || "ONE_MINUTE").toUpperCase();

  if (!MARKETS[market]) {
    return res.status(400).json({
      success: false,
      error: "Invalid market."
    });
  }

  if (!INTERVALS.includes(interval)) {
    return res.status(400).json({
      success: false,
      error: "Invalid interval."
    });
  }

  const key = `${market}_${interval}`;
  const cached = candleCache.get(key);

  if (cached && Date.now() - cached.time < CACHE_TTL) {
    return res.json({
      ...cached.data,
      cached: true
    });
  }

  if (candleInflight.has(key)) {
    try {
      const result = await candleInflight.get(key);
      return res.json({ ...result, cached: true });
    } catch (error) {
      return res.status(error.statusCode || 502).json({
        success: false,
        market,
        error: error.message
      });
    }
  }

  if (Date.now() < historicalBlockedUntil) {
    if (cached) {
      return res.json({
        ...cached.data,
        cached: true,
        stale: true
      });
    }

    return res.status(503).json({
      success: false,
      market,
      error: "Historical API cooldown active.",
      retryAfter: Math.ceil(
        (historicalBlockedUntil - Date.now()) / 1000
      )
    });
  }

  const selected = MARKETS[market];

  const days = interval === "ONE_MINUTE" ? 2 : 5;
  const now = new Date();
  const from = new Date(now.getTime() - days * 86400000);

  const params = {
    exchange: selected.exchange,
    symboltoken: selected.token,
    interval,
    fromdate: formatIST(from),
    todate: formatIST(now)
  };

  const promise = (async () => {
    try {
      console.log("Historical request:", market, interval);

      const response = await requestHistorical(params);

      if (!response || response.status !== true) {
        const info = errorInfo(response);

        if (info.status === 403) {
          historicalBlockedUntil = Date.now() + COOLDOWN_403;
        }

        const error = new Error(info.message);
        error.statusCode = info.status || 502;
        throw error;
      }

      const candles = Array.isArray(response.data)
        ? response.data
        : [];

      const result = {
        success: true,
        market,
        name: selected.name,
        exchange: selected.exchange,
        interval,
        count: candles.length,
        candles,
        cached: false,
        updatedAt: new Date().toISOString()
      };

      candleCache.set(key, {
        data: result,
        time: Date.now()
      });

      return result;

    } catch (error) {
      const info = errorInfo(error);

      if (
        info.status === 403 ||
        /403|forbidden/i.test(error.message)
      ) {
        historicalBlockedUntil = Date.now() + COOLDOWN_403;
      }

      console.error(
        "Historical error:",
        market,
        info.status,
        error.message
      );

      if (cached) {
        return {
          ...cached.data,
          cached: true,
          stale: true,
          warning: error.message
        };
      }

      throw error;

    } finally {
      candleInflight.delete(key);
    }
  })();

  candleInflight.set(key, promise);

  try {
    const result = await promise;
    res.json(result);

  } catch (error) {
    const info = errorInfo(error);

    res.status(info.status === 403 ? 403 : 502).json({
      success: false,
      market,
      interval,
      error: error.message,
      errorcode: info.code,
      retryAfter: Math.max(
        0,
        Math.ceil((historicalBlockedUntil - Date.now()) / 1000)
      )
    });
  }
});

// Reconnect
app.post("/api/reconnect", async (req, res) => {
  if (loginInProgress || wsConnecting) {
    return res.status(409).json({
      success: false,
      error: "Connection already running."
    });
  }

  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }

  await connectAngelOne(true);

  res.json({
    success: angelStatus === "CONNECTED",
    angelOne: angelStatus,
    websocket: wsStatus,
    error: lastError
  });
});

app.get("*", (req, res) => {
  res.sendFile(path.join(__dirname, "public", "index.html"));
});

app.listen(PORT, () => {
  console.log(`AI Trading Bot Pro V7 running on ${PORT}`);
  connectAngelOne(true);

  setInterval(() => {
    if (
      angelStatus !== "CONNECTED" &&
      !loginInProgress &&
      !wsConnecting
    ) {
      connectAngelOne(true);
    }
  }, 60000);
});
