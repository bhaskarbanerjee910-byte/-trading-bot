
require("dotenv").config();

const express = require("express");
const path = require("path");
const { SmartAPI } = require("smartapi-javascript");
const { authenticator } = require("otplib");

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

const PORT = process.env.PORT || 3000;

const MARKETS = {
  NIFTY: {
    name: "NIFTY 50",
    exchange: "NSE",
    token: "99926000"
  },
  BANKNIFTY: {
    name: "BANKNIFTY",
    exchange: "NSE",
    token: "99926009"
  },
  SENSEX: {
    name: "SENSEX",
    exchange: "BSE",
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
let angelStatus = "NOT_CONNECTED";
let lastError = null;
let sessionExpiresAt = null;
let loginInProgress = false;
let lastLoginAttempt = 0;

function getEnv(...names) {
  for (const name of names) {
    const value = process.env[name];

    if (value && String(value).trim()) {
      return String(value).trim();
    }
  }

  return "";
}

// Indian Standard Time formatter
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

// Angel One login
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

  if (
    !apiKey ||
    !clientCode ||
    !password ||
    !totpSecret
  ) {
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
    angelStatus = "CONNECTED";
    lastError = null;

    sessionExpiresAt = new Date(
      Date.now() + 7.5 * 60 * 60 * 1000
    ).toISOString();

    console.log("Angel One connected successfully.");

  } catch (error) {
    smartApi = null;
    angelStatus = "AUTHENTICATION_FAILED";
    lastError = error.message || "Angel One login failed.";

    console.error("Angel login error:", lastError);

  } finally {
    loginInProgress = false;
  }
}

function requireConnection(res) {
  if (!smartApi || angelStatus !== "CONNECTED") {
    res.status(503).json({
      success: false,
      error: lastError || "Angel One is not connected.",
      angelOne: angelStatus
    });

    return false;
  }

  return true;
}

// Market quote API
async function getQuotes() {
  const exchangeTokens = {
    NSE: [
      MARKETS.NIFTY.token,
      MARKETS.BANKNIFTY.token
    ],
    BSE: [
      MARKETS.SENSEX.token
    ]
  };

  // Correct JavaScript SDK method
  const result = await smartApi.marketData({
    mode: "FULL",
    exchangeTokens
  });

  if (!result || result.status !== true) {
    const info = getAngelError(result);

    throw new Error(
      `Market API: ${info.message}; code: ${info.errorcode || "UNKNOWN"}`
    );
  }

  const fetched = Array.isArray(result.data?.fetched)
    ? result.data.fetched
    : [];

  const output = {};

  for (const [key, market] of Object.entries(MARKETS)) {
    const quote = fetched.find(
      item =>
        String(item.symbolToken) === market.token
    );

    if (!quote) {
      output[key] = {
        name: market.name,
        exchange: market.exchange,
        token: market.token,
        ltp: null,
        error: "Quote not returned by Angel One."
      };

      continue;
    }

    output[key] = {
      name: market.name,
      exchange: market.exchange,
      token: market.token,
      ltp: Number(quote.ltp),
      close: Number(quote.close),
      netChange: Number(quote.netChange),
      percentChange: Number(quote.percentChange),
      source: "ANGEL_ONE"
    };
  }

  return output;
}

// Status
app.get("/api/status", (req, res) => {
  res.json({
    status: "online",
    app: "AI Trading Bot Pro V5",
    mode: "PAPER_TRADING",
    angelOne: angelStatus,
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
    angelOne: angelStatus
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
    error: lastError
  });
});

// Market data
app.get("/api/market-data", async (req, res) => {
  if (!requireConnection(res)) return;

  try {
    const markets = await getQuotes();

    res.json({
      success: true,
      markets,
      updatedAt: new Date().toISOString()
    });

  } catch (error) {
    console.error("Market data error:", error);

    res.status(502).json({
      success: false,
      error: error.message
    });
  }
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

    console.log("Candle request:", market, params);

    const response = await smartApi.getCandleData(params);

    if (!response || response.status !== true) {
      const info = getAngelError(response);

      console.error("Angel Candle API error:", {
        market,
        ...info
      });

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
    console.error("Candle request exception:", error);

    res.status(502).json({
      success: false,
      market,
      error: error.message || "Candle request failed.",
      details: error.response?.data || null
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

  setInterval(() => {
    if (angelStatus !== "CONNECTED") {
      connectAngelOne(true);
    }
  }, 60000);
});
