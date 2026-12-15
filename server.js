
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

const ALLOWED_INTERVALS = [
  "ONE_MINUTE",
  "THREE_MINUTE",
  "FIVE_MINUTE",
  "TEN_MINUTE",
  "FIFTEEN_MINUTE",
  "THIRTY_MINUTE",
  "ONE_HOUR",
  "ONE_DAY"
];

let smartApi = null;
let webSocket = null;

let angelStatus = "NOT_CONNECTED";
let wsStatus = "DISCONNECTED";
let lastError = null;
let sessionExpiresAt = null;

let loginInProgress = false;
let wsConnecting = false;
let reconnectTimer = null;
let lastLoginAttempt = 0;
let socketGeneration = 0;

const sseClients = new Set();
const quoteCache = {};

for (const [key, market] of Object.entries(MARKETS)) {
  quoteCache[key] = {
    name: market.name,
    exchange: market.exchange,
    token: market.token,
    ltp: null,
    close: null,
    netChange: null,
    percentChange: null,
    source: "ANGEL_ONE_WEBSOCKET",
    updatedAt: null
  };
}

function getEnv(...names) {
  for (const name of names) {
    const value = process.env[name];

    if (value && String(value).trim()) {
      return String(value).trim();
    }
  }

  return "";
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

  const p = {};

  for (const item of parts) {
    p[item.type] = item.value;
  }

  return `${p.year}-${p.month}-${p.day} ${p.hour}:${p.minute}`;
}

function getAngelError(response) {
  return {
    status: response?.status ?? null,
    message: response?.message || "Unknown Angel One error",
    errorcode:
      response?.errorcode ||
      response?.errorCode ||
      null
  };
}

function normalizeToken(token) {
  return String(token || "")
    .replace(/"/g, "")
    .replace(/\u0000/g, "")
    .trim();
}

function sendSSE(event, data) {
  const message =
    `event: ${event}\n` +
    `data: ${JSON.stringify(data)}\n\n`;

  for (const client of sseClients) {
    try {
      client.write(message);
    } catch (_) {
      sseClients.delete(client);
    }
  }
}

function updateQuoteFromTick(tick) {
  if (!tick || typeof tick !== "object") return;

  const token = normalizeToken(tick.token);

  const marketEntry = Object.entries(MARKETS).find(
    ([key, market]) => market.token === token
  );

  if (!marketEntry) return;

  const [key, market] = marketEntry;

  const rawLtp = Number(tick.last_traded_price);

  if (!Number.isFinite(rawLtp) || rawLtp <= 0) {
    return;
  }

  const ltp = rawLtp / 100;

  let close = quoteCache[key].close;

  if (tick.close_price !== undefined) {
    const rawClose = Number(tick.close_price);

    if (Number.isFinite(rawClose) && rawClose > 0) {
      close = rawClose / 100;
    }
  }

  const netChange =
    Number.isFinite(close) && close > 0
      ? ltp - close
      : null;

  const percentChange =
    Number.isFinite(close) && close > 0
      ? (netChange / close) * 100
      : null;

  quoteCache[key] = {
    name: market.name,
    exchange: market.exchange,
    token: market.token,
    ltp,
    close: close ?? null,
    netChange,
    percentChange,
    source: "ANGEL_ONE_WEBSOCKET",
    updatedAt: new Date().toISOString()
  };

  sendSSE("market", {
    market: key,
    quote: quoteCache[key]
  });
}

function scheduleReconnect() {
  if (reconnectTimer || loginInProgress) return;

  reconnectTimer = setTimeout(async () => {
    reconnectTimer = null;

    if (angelStatus !== "CONNECTED") {
      await connectAngelOne(true);
    }
  }, 10000);
}

// Subscribe all three markets
function subscribeAllMarkets(socket) {
  const subscriptions = [
    {
      correlationID: "nifty_v6",
      action: 1,
      mode: 2,
      exchangeType: 1,
      tokens: [MARKETS.NIFTY.token]
    },
    {
      correlationID: "banknifty_v6",
      action: 1,
      mode: 2,
      exchangeType: 1,
      tokens: [MARKETS.BANKNIFTY.token]
    },
    {
      correlationID: "sensex_v6",
      action: 1,
      mode: 2,
      exchangeType: 3,
      tokens: [MARKETS.SENSEX.token]
    }
  ];

  for (const request of subscriptions) {
    socket.fetchData(request);

    console.log(
      "Subscription requested:",
      request.correlationID
    );
  }
}

async function connectWebSocket(sessionData) {
  if (wsConnecting) return;

  wsConnecting = true;
  wsStatus = "CONNECTING";

  const generation = ++socketGeneration;
  let socket = null;

  try {
    const apiKey = getEnv("ANGEL_API_KEY");

    const clientCode = getEnv(
      "ANGEL_CLIENT_ID",
      "ANGEL_CLIENT_CODE"
    );

    const jwtToken = sessionData?.jwtToken;

    let feedToken = sessionData?.feedToken;

    if (!feedToken && smartApi?.getfeedToken) {
      feedToken = await smartApi.getfeedToken();
    }

    if (!apiKey || !clientCode || !jwtToken || !feedToken) {
      throw new Error(
        "Angel One API key, Client ID, JWT or Feed Token missing."
      );
    }

    if (webSocket) {
      try {
        webSocket.close();
      } catch (_) {}

      webSocket = null;
    }

    socket = new WebSocketV2({
      jwttoken: jwtToken,
      apikey: apiKey,
      clientcode: clientCode,
      feedtype: feedToken
    });

    webSocket = socket;

    socket.on("tick", (tick) => {
      if (generation !== socketGeneration) return;

      try {
        updateQuoteFromTick(tick);
      } catch (error) {
        console.error(
          "Tick processing error:",
          error.message
        );
      }
    });

    // SDK custom error handling
    if (typeof socket.customError === "function") {
      socket.customError();
    }

    console.log("Starting Angel One WebSocket...");

    let timeout;

    try {
      await Promise.race([
        socket.connect(),
        new Promise((_, reject) => {
          timeout = setTimeout(() => {
            reject(
              new Error(
                "WebSocket connection timeout after 15 seconds."
              )
            );
          }, 15000);
        })
      ]);
    } finally {
      clearTimeout(timeout);
    }

    if (generation !== socketGeneration) {
      try {
        socket.close();
      } catch (_) {}

      return;
    }

    console.log("WebSocket handshake successful.");

    subscribeAllMarkets(socket);

    wsStatus = "CONNECTED";
    lastError = null;

    sendSSE("status", {
      angelOne: angelStatus,
      websocket: wsStatus
    });

    console.log("Angel One WebSocket connected.");

  } catch (error) {
    wsStatus = "ERROR";

    if (generation === socketGeneration) {
      webSocket = null;
    }

    if (socket) {
      try {
        socket.close();
      } catch (_) {}
    }

    lastError =
      error.message || "WebSocket connection failed.";

    console.error(
      "WebSocket connection failed:",
      lastError
    );

    throw error;

  } finally {
    wsConnecting = false;
  }
}

async function connectAngelOne(force = false) {
  if (loginInProgress || wsConnecting) return;

  if (
    !force &&
    Date.now() - lastLoginAttempt < 60000
  ) {
    return;
  }

  loginInProgress = true;
  lastLoginAttempt = Date.now();

  const apiKey = getEnv("ANGEL_API_KEY");

  const clientCode = getEnv(
    "ANGEL_CLIENT_ID",
    "ANGEL_CLIENT_CODE"
  );

  const password = getEnv(
    "ANGEL_PASSWORD",
    "ANGEL_PIN"
  );

  const totpSecret = getEnv("ANGEL_TOTP_SECRET");

  if (!apiKey || !clientCode || !password || !totpSecret) {
    angelStatus = "MISSING_CREDENTIALS";
    lastError = "Missing Angel One environment variables.";

    loginInProgress = false;
    return;
  }

  try {
    angelStatus = "CONNECTING";
    wsStatus = "CONNECTING";
    lastError = null;

    sendSSE("status", {
      angelOne: angelStatus,
      websocket: wsStatus
    });

    const totp = authenticator.generate(
      totpSecret.replace(/\s/g, "")
    );

    const api = new SmartAPI({
      api_key: apiKey,
      client_code: clientCode
    });

    console.log("Starting Angel One login...");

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
      const info = getAngelError(session);

      throw new Error(
        `${info.message} (${info.errorcode || "NO_CODE"})`
      );
    }

    smartApi = api;

    sessionExpiresAt = new Date(
      Date.now() + 7.5 * 60 * 60 * 1000
    ).toISOString();

    console.log("Angel One login successful.");

    await connectWebSocket(session.data);

    angelStatus = "CONNECTED";
    wsStatus = "CONNECTED";
    lastError = null;

    sendSSE("status", {
      angelOne: angelStatus,
      websocket: wsStatus
    });

  } catch (error) {
    angelStatus = "CONNECTION_FAILED";
    wsStatus = "ERROR";

    lastError =
      error.message || "Angel One connection failed.";

    console.error("Angel One error:", lastError);

    sendSSE("status", {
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

function requireConnection(res) {
  if (!smartApi || angelStatus !== "CONNECTED") {
    res.status(503).json({
      success: false,
      error: lastError || "Angel One is not connected.",
      angelOne: angelStatus,
      websocket: wsStatus
    });

    return false;
  }

  return true;
}

// STATUS
app.get("/api/status", (req, res) => {
  res.json({
    status: "online",
    app: "AI Trading Bot Pro V6",
    mode: "PAPER_TRADING",
    angelOne: angelStatus,
    websocket: wsStatus,
    lastError,
    sessionExpiresAt,
    markets: Object.keys(MARKETS),

    dataProviders: {
      angelOneConfigured: Boolean(
        getEnv("ANGEL_API_KEY") &&
        getEnv("ANGEL_CLIENT_ID", "ANGEL_CLIENT_CODE") &&
        getEnv("ANGEL_PASSWORD", "ANGEL_PIN") &&
        getEnv("ANGEL_TOTP_SECRET")
      ),

      forexConfigured: Boolean(
        getEnv("TWELVE_DATA_API_KEY")
      )
    },

    realOrdersEnabled: false
  });
});

// HEALTH
app.get("/api/health", (req, res) => {
  res.json({
    status: "ok",
    angelOne: angelStatus,
    websocket: wsStatus
  });
});

// MARKETS
app.get("/api/markets", (req, res) => {
  res.json({
    success: true,
    markets: MARKETS
  });
});

// LIVE STREAM
app.get("/api/live-stream", (req, res) => {
  res.setHeader(
    "Content-Type",
    "text/event-stream"
  );

  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");
  res.setHeader("X-Accel-Buffering", "no");

  if (typeof res.flushHeaders === "function") {
    res.flushHeaders();
  }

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

// RECONNECT
app.post("/api/reconnect", async (req, res) => {
  if (loginInProgress || wsConnecting) {
    return res.status(409).json({
      success: false,
      error: "Connection attempt already running.",
      angelOne: angelStatus,
      websocket: wsStatus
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

// LIVE MARKET DATA
app.get("/api/market-data", (req, res) => {
  res.json({
    success: true,
    markets: quoteCache,
    websocket: wsStatus,
    updatedAt: new Date().toISOString()
  });
});

// HISTORICAL CANDLES
app.get("/api/candles", async (req, res) => {
  if (!requireConnection(res)) return;

  const market = String(
    req.query.market || "NIFTY"
  ).toUpperCase();

  const interval = String(
    req.query.interval || "FIVE_MINUTE"
  ).toUpperCase();

  if (!MARKETS[market]) {
    return res.status(400).json({
      success: false,
      error: "Invalid market."
    });
  }

  if (!ALLOWED_INTERVALS.includes(interval)) {
    return res.status(400).json({
      success: false,
      error: "Invalid candle interval."
    });
  }

  const selected = MARKETS[market];

  try {
    const now = new Date();

    let daysBack = 5;

    if (interval === "ONE_MINUTE") daysBack = 2;
    if (interval === "ONE_DAY") daysBack = 180;
    if (interval === "ONE_HOUR") daysBack = 30;

    const from = new Date(
      now.getTime() -
      daysBack * 24 * 60 * 60 * 1000
    );

    const params = {
      exchange: selected.exchange,
      symboltoken: selected.token,
      interval,
      fromdate: formatIST(from),
      todate: formatIST(now)
    };

    const response = await smartApi.getCandleData(params);

    if (!response || response.status !== true) {
      const info = getAngelError(response);

      return res.status(502).json({
        success: false,
        market,
        error: info.message,
        errorcode: info.errorcode,
        angelResponse: info,
        request: params
      });
    }

    const candles = Array.isArray(response.data)
      ? response.data
      : [];

    res.json({
      success: true,
      market,
      name: selected.name,
      exchange: selected.exchange,
      interval,
      count: candles.length,
      candles,
      updatedAt: new Date().toISOString()
    });

  } catch (error) {
    console.error(
      "Candle request error:",
      error.message
    );

    res.status(502).json({
      success: false,
      market,
      error: error.message || "Candle request failed."
    });
  }
});

// FRONTEND
app.get("*", (req, res) => {
  res.sendFile(
    path.join(__dirname, "public", "index.html")
  );
});

// START SERVER
app.listen(PORT, () => {
  console.log(
    `AI Trading Bot Pro V6 running on port ${PORT}`
  );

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
