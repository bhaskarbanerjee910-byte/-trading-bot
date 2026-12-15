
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
  NIFTY: { name: "NIFTY 50", exchange: "NSE", token: "99926000" },
  BANKNIFTY: { name: "BANKNIFTY", exchange: "NSE", token: "99926009" },
  SENSEX: { name: "SENSEX", exchange: "BSE", token: "99919000" }
};

const ALLOWED_INTERVALS = new Set([
  "ONE_MINUTE", "THREE_MINUTE", "FIVE_MINUTE",
  "TEN_MINUTE", "FIFTEEN_MINUTE", "THIRTY_MINUTE",
  "ONE_HOUR", "ONE_DAY"
]);

let smartApi = null;
let angelStatus = "NOT_CONNECTED";
let lastError = null;
let sessionExpiresAt = null;
let loginInProgress = false;
let lastLoginAttempt = 0;

function getEnv(...names) {
  for (const name of names) {
    const value = process.env[name];
    if (value && String(value).trim()) return String(value).trim();
  }
  return "";
}

function formatAngelDate(date) {
  const pad = n => String(n).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

async function connectAngelOne(force = false) {
  if (loginInProgress) return;
  if (!force && Date.now() - lastLoginAttempt < 60000) return;

  loginInProgress = true;
  lastLoginAttempt = Date.now();

  const apiKey = getEnv("ANGEL_API_KEY");
  const clientCode = getEnv("ANGEL_CLIENT_ID", "ANGEL_CLIENT_CODE");
  const password = getEnv("ANGEL_PASSWORD", "ANGEL_PIN");
  const totpSecret = getEnv("ANGEL_TOTP_SECRET");

  if (!apiKey || !clientCode || !password || !totpSecret) {
    angelStatus = "MISSING_CREDENTIALS";
    lastError = "Missing one or more Angel One environment variables.";
    loginInProgress = false;
    return;
  }

  try {
    angelStatus = "CONNECTING";

    const totp = authenticator.generate(
      totpSecret.replace(/\s/g, "")
    );

    const api = new SmartAPI({ api_key: apiKey });

    const session = await api.generateSession(
      clientCode,
      password,
      totp
    );

    if (
      !session ||
      session.status !== true ||
      !session.data ||
      !session.data.jwtToken
    ) {
      throw new Error(
        session?.message || "Angel One authentication failed."
      );
    }

    smartApi = api;
    angelStatus = "CONNECTED";
    lastError = null;

    sessionExpiresAt = new Date(
      Date.now() + 7.5 * 60 * 60 * 1000
    ).toISOString();

    console.log("Angel One session connected.");

  } catch (error) {
    smartApi = null;
    angelStatus = "AUTHENTICATION_FAILED";
    lastError = error.message || "Unknown Angel One login error";

    console.error("Angel One login error:", lastError);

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

async function getQuotes() {
  const result = await smartApi.getMarketData("FULL", {
    NSE: [
      MARKETS.NIFTY.token,
      MARKETS.BANKNIFTY.token
    ],
    BSE: [
      MARKETS.SENSEX.token
    ]
  });

  if (!result || result.status !== true) {
    throw new Error(
      result?.message || "Angel One quote request failed."
    );
  }

  const fetched =
    result.data && Array.isArray(result.data.fetched)
      ? result.data.fetched
      : [];

  const output = {};

  for (const [key, market] of Object.entries(MARKETS)) {
    const quote = fetched.find(
      item => String(item.symbolToken) === market.token
    );

    if (quote) {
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
    } else {
      output[key] = {
        name: market.name,
        exchange: market.exchange,
        token: market.token,
        ltp: null,
        close: null,
        netChange: null,
        percentChange: null,
        error: "Quote not returned for this instrument."
      };
    }
  }

  return output;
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

app.get("/api/health", (req, res) => {
  res.json({
    status: "ok",
    angelOne: angelStatus
  });
});

app.get("/api/markets", (req, res) => {
  res.json({
    success: true,
    markets: MARKETS
  });
});

app.post("/api/reconnect", async (req, res) => {
  await connectAngelOne(true);

  res.json({
    success: angelStatus === "CONNECTED",
    angelOne: angelStatus,
    error: lastError
  });
});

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
    lastError = error.message || "Quote request failed";

    console.error("Market quote error:", lastError);

    res.status(502).json({
      success: false,
      error: lastError
    });
  }
});

app.get("/api/candles", async (req, res) => {
  if (!requireConnection(res)) return;

  try {
    const market = String(
      req.query.market || "NIFTY"
    ).toUpperCase();

    const interval = String(
      req.query.interval || "FIVE_MINUTE"
    ).toUpperCase();

    if (!MARKETS[market]) {
      return res.status(400).json({
        success: false,
        error: "Invalid market. Use NIFTY, BANKNIFTY or SENSEX."
      });
    }

    if (!ALLOWED_INTERVALS.has(interval)) {
      return res.status(400).json({
        success: false,
        error: "Unsupported candle interval."
      });
    }

    const selected = MARKETS[market];
    const now = new Date();

    const daysBack =
      interval === "ONE_DAY" ? 180 : 5;

    const from = new Date(
      now.getTime() - daysBack * 24 * 60 * 60 * 1000
    );

    const response = await smartApi.getCandleData({
      exchange: selected.exchange,
      symboltoken: selected.token,
      interval,
      fromdate: formatAngelDate(from),
      todate: formatAngelDate(now)
    });

    if (!response || response.status !== true) {
      throw new Error(
        response?.message ||
        "Angel One candle API returned an unsuccessful response."
      );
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
      candles
    });

  } catch (error) {
    console.error("Candle API error:", error.message);

    res.status(502).json({
      success: false,
      error: error.message || "Unable to fetch candle data."
    });
  }
});

app.get("*", (req, res) => {
  res.sendFile(
    path.join(__dirname, "public", "index.html")
  );
});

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
