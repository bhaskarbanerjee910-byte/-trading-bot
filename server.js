
require("dotenv").config();

const express = require("express");
const path = require("path");
const {
  SmartAPI,
  WebSocketV2
} = require("smartapi-javascript");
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
let lastLoginAttempt = 0;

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

function updateQuoteFromTick(tick) {
  if (!tick || typeof tick !== "object") return;

  const token = normalizeToken(tick.token);

  const marketEntry = Object.entries(MARKETS).find(
    ([key, market]) => market.token === token
  );

  if (!marketEntry) return;

  const [key, market] = marketEntry;

  // Angel One WebSocket prices are sent in paise.
  const rawLtp = Number(tick.last_traded_price);

  if (!Number.isFinite(rawLtp) || rawLtp <= 0) return;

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
}

function subscribeMarket(exchangeType, tokens, label) {
  if (!webSocket) return;

  webSocket.fetchData({
    correlationID: `market_${label}_${Date.now()}`,
    action: 1,
    mode: 2,
    exchangeType,
    tokens
  });

  console.log(
    `WebSocket subscribed: ${label}`,
    tokens
  );
}

async function connectWebSocket(sessionData) {
  if (wsConnecting) return;

  const apiKey = getEnv("ANGEL_API_KEY");
  const clientCode = getEnv(
    "ANGEL_CLIENT_ID",
    "ANGEL_CLIENT_CODE"
  );

  const jwtToken = sessionData?.jwtToken;
  const feedToken = sessionData?.feedToken;

  if (!jwtToken || !feedToken) {
    throw new Error(
      "Angel One login response is missing JWT token or feed token."
    );
  }

  if (!apiKey || !clientCode) {
    throw new Error(
      "Angel One API key or client ID is missing."
    );
  }

  wsConnecting = true;
  wsStatus = "CONNECTING";

  try {
    if (webSocket) {
      try {
        webSocket.close();
      } catch (_) {}
      webSocket = null;
    }

    const socket = new WebSocketV2({
      jwttoken: jwtToken,
      apikey: apiKey,
      clientcode: clientCode,
      feedtype: feedToken
    });

    webSocket = socket;

    // Register tick handler before connecting.
    socket.on("tick", (tick) => {
      try {
        updateQuoteFromTick(tick);
      } catch (error) {
        console.error("Tick processing error:", error.message);
      }
    });

    await socket.connect();

    // Subscribe separately for NSE and BSE.
    subscribeMarket(
      1,
      [
        MARKETS.NIFTY.token,
        MARKETS.BANKNIFTY.token
      ],
      "NSE"
    );

    subscribeMarket(
      3,
      [
        MARKETS.SENSEX.token
      ],
      "BSE"
    );

    wsStatus = "CONNECTED";
    console.log("Angel One WebSocket connected.");

  } catch (error) {
    wsStatus = "ERROR";
    webSocket = null;

    console.error(
      "WebSocket connection error:",
      error.message
    );

    throw error;

  } finally {
    wsConnecting = false;
  }
}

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

    const totp = authenticator.generate(
      totpSecret.replace(/\s/g, "")
    );

    const api = new SmartAPI({
      api_key: apiKey,
      client_code: clientCode
    });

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

    await connectWebSocket(session.data);

    angelStatus = "CONNECTED";
    lastError = null;

    console.log("Angel One login successful.");

  } catch (error) {
    angelStatus = "CONNECTION_FAILED";
    lastError = error.message || "Angel One connection failed.";

    console.error("Angel One error:", lastError);

  } finally {
    loginInProgress = false;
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

// Status
app.get("/api/status", (req, res) => {
  res.json({
    status: "online",
    app: "AI Trading Bot Pro V5",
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

// Health
app.get("/api/health", (req, res) => {
  res.json({
    status: "ok",
    angelOne: angelStatus,
    websocket: wsStatus
  });
});

// Markets list
app.get("/api/markets", (req, res) => {
  res.json({
    success: true,
    markets: MARKETS
  });
});

// Reconnect
app.post("/api/reconnect", async (req, res) => {
  await connectAngelOne(true);

  res.json({
    success: angelStatus === "CONNECTED",
    angelOne: angelStatus,
    websocket: wsStatus,
    error: lastError
  });
});

// Live market data from WebSocket cache
app.get("/api/market-data", (req, res) => {
  if (!requireConnection(res)) return;

  res.json({
    success: true,
    markets: quoteCache,
    websocket: wsStatus,
    updatedAt: new Date().toISOString()
  });
});

// Historical candles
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
    console.error("Candle request error:", error);

    res.status(502).json({
      success: false,
      market,
      error: error.message || "Candle request failed."
    });
  }
});

// Frontend
app.get("*", (req, res) => {
  res.sendFile(
    path.join(__dirname, "public", "index.html")
  );
});

// Start server
app.listen(PORT, () => {
  console.log(
    `AI Trading Bot Pro V5 running on port ${PORT}`
  );

  connectAngelOne(true);

  // Retry login if connection is lost.
  setInterval(() => {
    if (
      angelStatus !== "CONNECTED" &&
      !loginInProgress
    ) {
      connectAngelOne(true);
    }
  }, 60000);
});
