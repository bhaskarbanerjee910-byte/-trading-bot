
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

const ALLOWED_INTERVALS = new Set([
  "ONE_MINUTE",
  "THREE_MINUTE",
  "FIVE_MINUTE",
  "TEN_MINUTE",
  "FIFTEEN_MINUTE",
  "THIRTY_MINUTE",
  "ONE_HOUR",
  "ONE_DAY"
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
    if (value && String(value).trim()) {
      return String(value).trim();
    }
  }
  return "";
}

// Always format date in Indian Standard Time.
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

async function connectAngelOne(force = false) {
  if (loginInProgress) return;

  if (!force && Date.now() - lastLoginAttempt < 60000) {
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

    console.log("Angel One connected successfully.");

  } catch (error) {
    smartApi = null;
    angelStatus = "AUTHENTICATION_FAILED";
    lastError = error.message || "Login failed.";

    console.error("Angel login error:", lastError);

  } finally {
    loginInProgress = false;
  }
}

function requireConnection(res) {
  if (!smartApi || angelStatus !== "CONNECTED") {
    res.status(503).json({
      success: false,
      error: lastError || "Angel One not connected.",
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

    output[key] = quote
      ? {
          name: market.name,
          exchange: market.exchange,
          token: market.token,
          ltp: Number(quote.ltp),
          close: Number(quote.close),
          netChange: Number(quote.netChange),
          percentChange: Number(quote.percentChange),
          source: "ANGEL_ONE"
        }
      : {
          name: market.name,
          exchange: market.exchange,
          token: market.token,
          ltp: null,
          error: "Quote not returned."
        };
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

    console.error("Market quote error:", error);

    res.status(502).json({
      success: false,
      error: lastError
    });
  }
});

// Historical candle API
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

  if (!ALLOWED_INTERVALS.has(interval)) {
    return res.status(400).json({
      success: false,
      error: "Unsupported interval."
    });
  }

  const selected = MARKETS[market];

  try {
    const now = new Date();

    const daysBack =
      interval === "ONE_MINUTE" ? 2 :
      interval === "THREE_MINUTE" ? 5 :
      interval === "FIVE_MINUTE" ? 5 :
      interval === "ONE_DAY" ? 180 : 10;

    const from = new Date(
      now.getTime() - daysBack * 24 * 60 * 60 * 1000
    );

    const params = {
      exchange: selected.exchange,
      symboltoken: selected.token,
      interval,
      fromdate: formatIST(from),
      todate: formatIST(now)
    };

    console.log("Candle request:", {
      market,
      ...params
    });

    const response = await smartApi.getCandleData(params);

    if (!response || response.status !== true) {
      const message =
        response?.message || "Unknown Angel One candle error";

      const errorCode =
        response?.errorcode || "NO_ERROR_CODE";

      console.error("Angel One candle failure:", {
        market,
        errorCode,
        message,
        params
      });

      return res.status(502).json({
        success: false,
        market,
        error: message,
        errorcode: errorCode,
        angelResponse: {
          status: response?.status ?? false,
          message,
          errorcode: errorCode
        },
        request: {
          exchange: params.exchange,
          symboltoken: params.symboltoken,
          interval: params.interval,
          fromdate: params.fromdate,
          todate: params.todate
        }
      });
    }

    const candles = Array.isArray(response.data)
      ? response.data
      : [];

    console.log(
      `${market}: ${candles.length} candles received`
    );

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
    console.error("Candle API exception:", error);

    res.status(502).json({
      success: false,
      market,
      error: error.message || "Unable to fetch candle data.",
      details: error.response?.data || null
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
