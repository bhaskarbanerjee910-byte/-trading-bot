
require("dotenv").config();

const express = require("express");
const path = require("path");
const { SmartAPI, WebSocketV2 } = require("smartapi-javascript");
const { authenticator } = require("otplib");

const app = express();
app.use(express.json({ limit: "100kb" }));
app.use(express.static(path.join(__dirname, "public")));

const PORT = Number(process.env.PORT) || 3000;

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

// Historical API: conservative request spacing.
// Check the current Angel One API limits before changing this.
const CACHE_TTL = 55000;
const REQUEST_GAP = 400;
const COOLDOWN_403 = 300000;
const SESSION_REFRESH_MS = 6 * 60 * 60 * 1000;

let smartApi = null;
let sessionData = null;
let webSocket = null;

let angelStatus = "CONNECTING";
let wsStatus = "DISCONNECTED";
let lastError = null;
let sessionExpiresAt = null;

let loginInProgress = false;
let wsConnecting = false;
let lastLoginAttempt = 0;

let reconnectTimer = null;
let sessionTimer = null;
let socketGeneration = 0;
let reconnectDelay = 5000;

let historicalQueue = Promise.resolve();
let lastHistoricalRequestAt = 0;

const candleCache = new Map();
const candleInflight = new Map();
const sseClients = new Set();

const marketHistoricalState = {};
const quoteCache = {};

for (const [key, market] of Object.entries(MARKETS)) {
  marketHistoricalState[key] = {
    blockedUntil: 0,
    lastError: null,
    lastSuccessAt: null,
    lastCount: 0
  };

  quoteCache[key] = {
    name: market.name,
    exchange: market.exchange,
    token: market.token,
    ltp: null,
    close: null,
    netChange: null,
    percentChange: null,
    updatedAt: null
  };
}

function env(...keys) {
  for (const key of keys) {
    const value = process.env[key];
    if (value && String(value).trim()) {
      return String(value).trim();
    }
  }
  return "";
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function formatIST(date) {
  const parts = new Intl.DateTimeFormat("en-GB", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23"
  }).formatToParts(date);

  const v = Object.fromEntries(
    parts.map(p => [p.type, p.value])
  );

  return `${v.year}-${v.month}-${v.day} ${v.hour}:${v.minute}`;
}

function errorInfo(error) {
  const candidates = [
    error?.statusCode,
    error?.status,
    error?.response?.status,
    error?.response?.statusCode,
    error?.cause?.statusCode,
    error?.cause?.status,
    error?.response?.data?.statusCode
  ];

  let status = 0;

  for (const value of candidates) {
    const n = Number(value);

    if (
      Number.isFinite(n) &&
      n >= 100 &&
      n <= 599
    ) {
      status = n;
      break;
    }
  }

  const responseData = error?.response?.data;

  const message = String(
    error?.message ||
    responseData?.message ||
    responseData?.error ||
    "Angel One API error"
  );

  if (!status && /\b403\b|forbidden/i.test(message)) {
    status = 403;
  }

  return {
    status,
    message,
    code:
      error?.errorcode ||
      error?.errorCode ||
      responseData?.errorcode ||
      responseData?.errorCode ||
      null
  };
}

function broadcast(event, data) {
  const packet =
    `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;

  for (const client of sseClients) {
    try {
      client.write(packet);
    } catch (_) {
      sseClients.delete(client);
    }
  }
}

function publicStatus() {
  const perMarket = {};

  for (const market of Object.keys(MARKETS)) {
    const s = marketHistoricalState[market];

    perMarket[market] = {
      cooldownActive: Date.now() < s.blockedUntil,
      retryAfter: Math.max(
        0,
        Math.ceil((s.blockedUntil - Date.now()) / 1000)
      ),
      lastError: s.lastError,
      lastSuccessAt: s.lastSuccessAt,
      lastCount: s.lastCount
    };
  }

  return {
    status: "online",
    app: "AARADHYA TRADING BOT",
    mode: "PAPER_TRADING",
    angelOne: angelStatus,
    websocket: wsStatus,
    lastError,
    sessionExpiresAt,
    markets: Object.keys(MARKETS),

    historicalAPI: {
      cacheEnabled: true,
      cacheTTLSeconds: CACHE_TTL / 1000,
      globalRequestGapMilliseconds: REQUEST_GAP,
      cooldownSeconds: COOLDOWN_403 / 1000,
      perMarket
    },

    realOrdersEnabled: false
  };
}

// -----------------------------
// REAL-TIME QUOTE HANDLING
// -----------------------------

function updateQuote(tick) {
  if (!tick) return;

  const token = String(
    tick.token ??
    tick.symbolToken ??
    ""
  ).trim();

  const found = Object.entries(MARKETS).find(
    ([, market]) => market.token === token
  );

  if (!found) return;

  const [key, market] = found;

  const rawPrice = Number(
    tick.last_traded_price ??
    tick.lastTradedPrice ??
    tick.ltp
  );

  if (!Number.isFinite(rawPrice) || rawPrice <= 0) {
    return;
  }

  // Angel One market prices are commonly supplied in paise.
  const ltp = rawPrice / 100;

  let close = quoteCache[key].close;

  const rawClose =
    tick.close_price ??
    tick.closePrice;

  if (rawClose != null) {
    const n = Number(rawClose);

    if (Number.isFinite(n) && n > 0) {
      close = n / 100;
    }
  }

  const change =
    close > 0 ? ltp - close : null;

  quoteCache[key] = {
    name: market.name,
    exchange: market.exchange,
    token: market.token,
    ltp,
    close: close ?? null,
    netChange: change,
    percentChange:
      close > 0 ? (change / close) * 100 : null,
    updatedAt: new Date().toISOString()
  };

  broadcast("market", {
    market: key,
    quote: quoteCache[key]
  });
}

// -----------------------------
// WEBSOCKET MANAGEMENT
// -----------------------------

function clearSocket() {
  socketGeneration++;

  if (webSocket) {
    try {
      webSocket.close();
    } catch (_) {}
  }

  webSocket = null;
}

function scheduleReconnect() {
  if (reconnectTimer || loginInProgress) {
    return;
  }

  const delay = reconnectDelay;

  reconnectDelay = Math.min(
    reconnectDelay * 2,
    60000
  );

  reconnectTimer = setTimeout(async () => {
    reconnectTimer = null;

    if (sessionData && smartApi) {
      try {
        await connectWebSocket(sessionData);
      } catch (error) {
        console.error(
          "WebSocket reconnect:",
          error?.message || error
        );

        scheduleReconnect();
      }
    } else {
      await connectAngelOne(true);
    }
  }, delay);
}

async function connectWebSocket(session) {
  if (wsConnecting) return;

  const apiKey = env("ANGEL_API_KEY");
  const clientCode = env(
    "ANGEL_CLIENT_ID",
    "ANGEL_CLIENT_CODE"
  );

  let feedToken = session?.feedToken;

  if (!feedToken && smartApi) {
    feedToken = await smartApi.getfeedToken();
  }

  if (
    !apiKey ||
    !clientCode ||
    !session?.jwtToken ||
    !feedToken
  ) {
    throw new Error(
      "WebSocket credentials missing. Check Render environment variables."
    );
  }

  wsConnecting = true;
  wsStatus = "CONNECTING";

  const generation = ++socketGeneration;
  let timeoutId;

  try {
    if (webSocket) {
      try {
        webSocket.close();
      } catch (_) {}
    }

    const socket = new WebSocketV2({
      jwttoken: session.jwtToken,
      apikey: apiKey,
      clientcode: clientCode,
      feedtype: feedToken
    });

    webSocket = socket;

    socket.on("tick", tick => {
      if (generation === socketGeneration) {
        updateQuote(tick);
      }
    });

    socket.on("error", error => {
      if (generation !== socketGeneration) return;

      wsStatus = "ERROR";

      lastError =
        error?.message || "WebSocket error";

      console.error("WebSocket error:", lastError);

      broadcast("status", {
        angelOne: angelStatus,
        websocket: wsStatus,
        error: lastError
      });
    });

    socket.on("close", () => {
      if (generation !== socketGeneration) return;

      wsStatus = "DISCONNECTED";

      broadcast("status", {
        angelOne: angelStatus,
        websocket: wsStatus
      });

      scheduleReconnect();
    });

    const timeout = new Promise((_, reject) => {
      timeoutId = setTimeout(
        () => reject(
          new Error("WebSocket connection timeout.")
        ),
        15000
      );
    });

    await Promise.race([
      socket.connect(),
      timeout
    ]);

    clearTimeout(timeoutId);

    if (generation !== socketGeneration) {
      try {
        socket.close();
      } catch (_) {}

      return;
    }

    // Subscribe to the three configured markets.
    for (const [key, market] of Object.entries(MARKETS)) {
      socket.fetchData({
        correlationID: `aaradhya_${key}`,
        action: 1,
        mode: 2,
        exchangeType: market.exchangeType,
        tokens: [market.token]
      });

      console.log(
        `WebSocket subscription requested: ${key}`
      );
    }

    wsStatus = "CONNECTED";
    angelStatus = "CONNECTED";
    lastError = null;
    reconnectDelay = 5000;

    broadcast("status", {
      angelOne: angelStatus,
      websocket: wsStatus
    });

    console.log("Angel One WebSocket connected.");

  } catch (error) {
    clearTimeout(timeoutId);
    wsStatus = "ERROR";
    throw error;

  } finally {
    wsConnecting = false;
  }
}

// -----------------------------
// ANGEL ONE LOGIN
// -----------------------------

async function connectAngelOne(force = false) {
  if (loginInProgress) return;

  if (
    !force &&
    Date.now() - lastLoginAttempt < 60000
  ) {
    return;
  }

  loginInProgress = true;
  lastLoginAttempt = Date.now();

  try {
    const apiKey = env("ANGEL_API_KEY");

    const clientCode = env(
      "ANGEL_CLIENT_ID",
      "ANGEL_CLIENT_CODE"
    );

    const password = env(
      "ANGEL_PASSWORD",
      "ANGEL_PIN"
    );

    const secret = env("ANGEL_TOTP_SECRET");

    if (!apiKey || !clientCode || !password || !secret) {
      throw new Error(
        "Angel One environment variables are missing in Render."
      );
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
        session?.message ||
        "Angel One login unsuccessful."
      );
    }

    smartApi = api;
    sessionData = session.data;

    sessionExpiresAt = new Date(
      Date.now() + SESSION_REFRESH_MS
    ).toISOString();

    clearSocket();

    await connectWebSocket(sessionData);

    angelStatus = "CONNECTED";
    lastError = null;

    if (sessionTimer) {
      clearTimeout(sessionTimer);
    }

    sessionTimer = setTimeout(
      () => connectAngelOne(true),
      SESSION_REFRESH_MS
    );

    broadcast("status", {
      angelOne: angelStatus,
      websocket: wsStatus
    });

    console.log("Angel One connected.");

  } catch (error) {
    angelStatus = "CONNECTION_FAILED";

    lastError =
      error?.message ||
      "Angel One connection failed.";

    console.error("Angel login:", lastError);

    broadcast("status", {
      angelOne: angelStatus,
      websocket: wsStatus,
      error: lastError
    });

  } finally {
    loginInProgress = false;

    if (angelStatus !== "CONNECTED") {
      scheduleReconnect();
    }
  }
}

// -----------------------------
// CONNECTION CHECK
// -----------------------------

function requireConnection(res) {
  if (
    !smartApi ||
    angelStatus !== "CONNECTED"
  ) {
    res.status(503).json({
      success: false,
      error:
        lastError ||
        "Angel One is not connected."
    });

    return false;
  }

  return true;
}

// -----------------------------
// HISTORICAL REQUEST QUEUE
// -----------------------------

function requestHistorical(market, params) {
  const task = historicalQueue.then(async () => {
    const state = marketHistoricalState[market];

    if (Date.now() < state.blockedUntil) {
      const e = new Error(
        `Historical API cooldown active for ${market}.`
      );

      e.statusCode = 403;
      throw e;
    }

    const wait = Math.max(
      0,
      REQUEST_GAP -
      (Date.now() - lastHistoricalRequestAt)
    );

    if (wait > 0) {
      await sleep(wait);
    }

    if (Date.now() < state.blockedUntil) {
      const e = new Error(
        `Historical API cooldown active for ${market}.`
      );

      e.statusCode = 403;
      throw e;
    }

    lastHistoricalRequestAt = Date.now();

    console.log(
      `Historical request started: ${market}`
    );

    try {
      const response =
        await smartApi.getCandleData(params);

      if (
        !response ||
        response.status !== true
      ) {
        console.error(
          `Historical API unsuccessful: ${market}`,
          JSON.stringify({
            status: response?.status,
            message: response?.message,
            errorcode: response?.errorcode
          })
        );

        const e = new Error(
          response?.message ||
          response?.errorcode ||
          "Historical API returned unsuccessful response."
        );

        e.statusCode = 502;
        e.errorcode = response?.errorcode || null;

        if (
          /403|forbidden/i.test(
            String(response?.message || "")
          )
        ) {
          e.statusCode = 403;
        }

        throw e;
      }

      const rows = Array.isArray(response.data)
        ? response.data.length
        : 0;

      state.lastError = null;
      state.lastSuccessAt = new Date().toISOString();
      state.lastCount = rows;

      console.log(
        `Historical request successful: ${market}, candles: ${rows}`
      );

      return response;

    } catch (error) {
      const info = errorInfo(error);

      if (info.status === 403) {
        state.blockedUntil =
          Date.now() + COOLDOWN_403;

        console.error(
          `Historical 403 cooldown started: ${market}`
        );
      }

      state.lastError = info.message;

      const wrapped = new Error(info.message);

      wrapped.statusCode =
        info.status || error.statusCode || 502;

      wrapped.errorcode =
        info.code || error.errorcode || null;

      throw wrapped;
    }
  });

  // Keep the queue alive after a failed request.
  historicalQueue = task.catch(() => {});

  return task;
}

// -----------------------------
// API ROUTES
// -----------------------------

app.get("/api/status", (req, res) => {
  res.json(publicStatus());
});

app.get("/api/health", (req, res) => {
  res.json({
    status: "ok",
    app: "AARADHYA TRADING BOT",
    mode: "PAPER_TRADING",
    angelOne: angelStatus,
    websocket: wsStatus,
    uptimeSeconds: Math.floor(process.uptime())
  });
});

app.get("/api/markets", (req, res) => {
  res.json({
    success: true,
    markets: quoteCache
  });
});

// -----------------------------
// LIVE STREAM (SSE)
// -----------------------------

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
    `event: snapshot\ndata: ${JSON.stringify({
      markets: quoteCache,
      angelOne: angelStatus,
      websocket: wsStatus
    })}\n\n`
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

// -----------------------------
// HISTORICAL CANDLES
// -----------------------------

app.get("/api/candles", async (req, res) => {
  if (!requireConnection(res)) return;

  const market = String(
    req.query.market || "NIFTY"
  ).toUpperCase();

  const interval = String(
    req.query.interval || "ONE_MINUTE"
  ).toUpperCase();

  if (!MARKETS[market]) {
    return res.status(400).json({
      success: false,
      error: "Invalid market."
    });
  }

  if (interval !== "ONE_MINUTE") {
    return res.status(400).json({
      success: false,
      market,
      error:
        "Server fetches ONE_MINUTE only. Five-minute candles are aggregated in the browser."
    });
  }

  const key = `${market}_${interval}`;

  const cached = candleCache.get(key);

  if (
    cached &&
    Date.now() - cached.time < CACHE_TTL
  ) {
    return res.json({
      ...cached.data,
      cached: true
    });
  }

  const state = marketHistoricalState[market];

  if (Date.now() < state.blockedUntil) {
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
      error:
        `Historical API cooldown active for ${market}.`,
      retryAfter: Math.ceil(
        (state.blockedUntil - Date.now()) / 1000
      )
    });
  }

  // Prevent duplicate requests for the same market.
  if (candleInflight.has(key)) {
    try {
      const result = await candleInflight.get(key);

      return res.json({
        ...result,
        cached: true
      });

    } catch (error) {
      return res.status(
        error.statusCode === 403 ? 503 : 502
      ).json({
        success: false,
        market,
        error: error.message,
        retryAfter: Math.max(
          0,
          Math.ceil(
            (state.blockedUntil - Date.now()) / 1000
          )
        )
      });
    }
  }

  const selected = MARKETS[market];

  const now = new Date();

  const from = new Date(
    now.getTime() - 2 * 86400000
  );

  const params = {
    exchange: selected.exchange,
    symboltoken: selected.token,
    interval: "ONE_MINUTE",
    fromdate: formatIST(from),
    todate: formatIST(now)
  };

  const promise = (async () => {
    try {
      console.log(
        `Historical request queued: ${market}`
      );

      const response = await requestHistorical(
        market,
        params
      );

      const candles = Array.isArray(response.data)
        ? response.data
        : [];

      const result = {
        success: true,
        market,
        name: selected.name,
        exchange: selected.exchange,
        interval: "ONE_MINUTE",
        count: candles.length,
        candles,
        cached: false,
        updatedAt: new Date().toISOString()
      };

      candleCache.set(key, {
        data: result,
        time: Date.now()
      });

      if (candles.length === 0) {
        console.warn(
          `No historical candles returned for ${market}.`
        );
      }

      return result;

    } catch (error) {
      const info = errorInfo(error);

      console.error(
        "Historical error:",
        market,
        info.status,
        info.message
      );

      if (cached) {
        return {
          ...cached.data,
          cached: true,
          stale: true,
          warning: info.message
        };
      }

      const wrapped = new Error(info.message);

      wrapped.statusCode =
        info.status || error.statusCode || 502;

      wrapped.errorcode =
        error.errorcode || info.code;

      throw wrapped;

    } finally {
      candleInflight.delete(key);
    }
  })();

  candleInflight.set(key, promise);

  try {
    const result = await promise;
    return res.json(result);

  } catch (error) {
    return res.status(
      error.statusCode === 403 ? 503 : 502
    ).json({
      success: false,
      market,
      interval,
      error: error.message,
      errorcode: error.errorcode || null,
      retryAfter: Math.max(
        0,
        Math.ceil(
          (state.blockedUntil - Date.now()) / 1000
        )
      )
    });
  }
});

// -----------------------------
// MANUAL RECONNECT
// -----------------------------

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
    success:
      angelStatus === "CONNECTED" &&
      wsStatus === "CONNECTED",

    angelOne: angelStatus,
    websocket: wsStatus,
    error: lastError
  });
});

// -----------------------------
// FRONTEND
// -----------------------------

app.get("*", (req, res) => {
  res.sendFile(
    path.join(__dirname, "public", "index.html")
  );
});

// -----------------------------
// SERVER START
// -----------------------------

const server = app.listen(PORT, () => {
  console.log(
    `AARADHYA TRADING BOT running on port ${PORT}`
  );

  console.log(
    "Mode: PAPER_TRADING - Real orders disabled"
  );

  connectAngelOne(true);
});

// -----------------------------
// GRACEFUL SHUTDOWN
// -----------------------------

function shutdown() {
  console.log("Server shutting down...");

  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
  }

  if (sessionTimer) {
    clearTimeout(sessionTimer);
  }

  clearSocket();

  for (const client of sseClients) {
    try {
      client.end();
    } catch (_) {}
  }

  server.close(() => {
    process.exit(0);
  });

  setTimeout(() => {
    process.exit(0);
  }, 5000).unref();
}

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
