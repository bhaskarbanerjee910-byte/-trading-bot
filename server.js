
require("dotenv").config();

const express = require("express");
const path = require("path");
const { SmartAPI } = require("smartapi-javascript");
const { authenticator } = require("otplib");

const app = express();

app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

let smartApi = null;
let angelStatus = "NOT_CONNECTED";
let lastError = null;
let sessionExpiresAt = null;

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

function getEnv(...names) {
  for (const name of names) {
    const value = process.env[name];
    if (value && value.trim()) return value.trim();
  }
  return "";
}

async function connectAngelOne() {
  const apiKey = getEnv("ANGEL_API_KEY");
  const clientCode = getEnv("ANGEL_CLIENT_ID", "ANGEL_CLIENT_CODE");
  const password = getEnv("ANGEL_PASSWORD", "ANGEL_PIN");
  const totpSecret = getEnv("ANGEL_TOTP_SECRET");

  if (!apiKey || !clientCode || !password || !totpSecret) {
    angelStatus = "MISSING_CREDENTIALS";
    lastError = "Angel One credentials missing";
    return;
  }

  try {
    const totp = authenticator.generate(
      totpSecret.replace(/\s/g, "")
    );

    const api = new SmartAPI({
      api_key: apiKey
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
      throw new Error(
        session?.message || "Authentication failed"
      );
    }

    smartApi = api;
    angelStatus = "CONNECTED";
    lastError = null;

    sessionExpiresAt = new Date(
      Date.now() + 8 * 60 * 60 * 1000
    ).toISOString();

    console.log("Angel One Connected Successfully");

  } catch (error) {
    smartApi = null;
    angelStatus = "AUTHENTICATION_FAILED";
    lastError = error.message;

    console.error("Angel One Error:", lastError);
  }
}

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
      angelOneConfigured: Boolean(getEnv("ANGEL_API_KEY")),
      forexConfigured: Boolean(getEnv("TWELVE_DATA_API_KEY"))
    },
    realOrdersEnabled: false
  });
});

app.get("/api/health", (req, res) => {
  res.json({
    status: "ok",
    angelOne: angelStatus
  });
});

// Market list
app.get("/api/markets", (req, res) => {
  res.json({
    success: true,
    markets: MARKETS
  });
});

// Historical candle data
app.get("/api/candles", async (req, res) => {
  try {
    if (!smartApi || angelStatus !== "CONNECTED") {
      return res.status(503).json({
        success: false,
        error: "Angel One is not connected"
      });
    }

    const market = String(req.query.market || "NIFTY")
      .toUpperCase();

    const interval = String(
      req.query.interval || "FIVE_MINUTE"
    ).toUpperCase();

    const allowedIntervals = [
      "ONE_MINUTE",
      "THREE_MINUTE",
      "FIVE_MINUTE",
      "TEN_MINUTE",
      "FIFTEEN_MINUTE",
      "THIRTY_MINUTE",
      "ONE_HOUR",
      "ONE_DAY"
    ];

    if (!MARKETS[market]) {
      return res.status(400).json({
        success: false,
        error: "Invalid market"
      });
    }

    if (!allowedIntervals.includes(interval)) {
      return res.status(400).json({
        success: false,
        error: "Invalid candle interval"
      });
    }

    const selected = MARKETS[market];

    const now = new Date();
    const from = new Date(
      now.getTime() - 5 * 24 * 60 * 60 * 1000
    );

    const formatDate = (date) => {
      const pad = (n) => String(n).padStart(2, "0");

      return (
        date.getFullYear() + "-" +
        pad(date.getMonth() + 1) + "-" +
        pad(date.getDate()) + " " +
        pad(date.getHours()) + ":" +
        pad(date.getMinutes())
      );
    };

    const response = await smartApi.getCandleData({
      exchange: selected.exchange,
      symboltoken: selected.token,
      interval,
      fromdate: formatDate(from),
      todate: formatDate(now)
    });

    if (!response || response.status !== true) {
      throw new Error(
        response?.message || "Candle data unavailable"
      );
    }

    const candles = response.data || [];

    res.json({
      success: true,
      market,
      name: selected.name,
      exchange: selected.exchange,
      interval,
      count: candles.length,
      candles
    });

  } catch (error) {
    console.error("Candle API Error:", error.message);

    res.status(500).json({
      success: false,
      error: error.message || "Unable to fetch candles"
    });
  }
});

app.get("/api/market-data", async (req, res) => {
  try {
    if (!smartApi || angelStatus !== "CONNECTED") {
      return res.status(503).json({
        success: false,
        error: "Angel One is not connected"
      });
    }

    const market = String(req.query.market || "NIFTY")
      .toUpperCase();

    if (!MARKETS[market]) {
      return res.status(400).json({
        success: false,
        error: "Invalid market"
      });
    }

    const selected = MARKETS[market];

    const result = await smartApi.getCandleData({
      exchange: selected.exchange,
      symboltoken: selected.token,
      interval: "ONE_MINUTE",
      fromdate: new Date(Date.now() - 15 * 60000)
        .toISOString()
        .replace("T", " ")
        .slice(0, 16),
      todate: new Date()
        .toISOString()
        .replace("T", " ")
        .slice(0, 16)
    });

    if (!result || result.status !== true) {
      throw new Error(result?.message || "Market data unavailable");
    }

    const candles = result.data || [];
    const latest = candles[candles.length - 1];

    res.json({
      success: true,
      market,
      name: selected.name,
      latest,
      candles
    });

  } catch (error) {
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
});

const PORT = process.env.PORT || 3000;

app.listen(PORT, () => {
  console.log("AI Trading Bot Pro V5 running on port " + PORT);
  connectAngelOne();
});
