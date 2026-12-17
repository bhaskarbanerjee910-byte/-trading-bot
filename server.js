
"use strict";

require("dotenv").config();

const express = require("express");
const path = require("path");

const app = express();

app.disable("x-powered-by");
app.use(express.json({ limit: "20kb" }));

const PORT = process.env.PORT || 3000;

const BASE_LOGIN_URL =
  "https://mis.kotaksecurities.com/login/1.0";

const NEO_FIN_KEY = "neotradeapi";

const CONFIG = {
  PROJECT: "AARADHYA TRADING BOT V20",
  BROKER: "Kotak Neo",
  MODE: "PAPER_TRADING_ONLY",
  REAL_ORDERS: false,
  SESSION_TIMEOUT: 12 * 60 * 60 * 1000,
  PAPER_BALANCE: 50000
};

const MARKET_CONFIG = {
  NIFTY: {
    name: "NIFTY 50",
    quoteSymbol: "nse_cm|Nifty 50",
    historyEnv: "NIFTY_HIST_NEOSYMBOL"
  },

  BANKNIFTY: {
    name: "BANK NIFTY",
    quoteSymbol: "nse_cm|Nifty Bank",
    historyEnv: "BANKNIFTY_HIST_NEOSYMBOL"
  },

  SENSEX: {
    name: "SENSEX",
    quoteSymbol: "bse_cm|SENSEX",
    historyEnv: "SENSEX_HIST_NEOSYMBOL"
  }
};

const INTERVAL_MAP = {
  "1": "1min",
  "5": "5min",
  "15": "15min"
};

let neoSession = {
  authenticated: false,
  viewToken: null,
  viewSid: null,
  tradeToken: null,
  tradeSid: null,
  baseUrl: null,
  createdAt: null
};

let paper = {
  balance: CONFIG.PAPER_BALANCE,
  trades: [],
  positions: {}
};

// =====================================
// COMMON HELPERS
// =====================================

function sendError(res, status, message) {
  return res.status(status).json({
    success: false,
    message
  });
}

function getAccessToken() {
  return process.env.KOTAK_ACCESS_TOKEN;
}

function clearNeoSession() {
  neoSession = {
    authenticated: false,
    viewToken: null,
    viewSid: null,
    tradeToken: null,
    tradeSid: null,
    baseUrl: null,
    createdAt: null
  };
}

function sessionExpired() {
  return Boolean(
    neoSession.authenticated &&
    neoSession.createdAt &&
    Date.now() - neoSession.createdAt >
      CONFIG.SESSION_TIMEOUT
  );
}

function checkSession() {
  if (sessionExpired()) {
    clearNeoSession();
    return false;
  }

  return neoSession.authenticated;
}

function safeBaseUrl() {
  if (!neoSession.baseUrl) {
    throw new Error("Kotak base URL unavailable");
  }

  const parsed = new URL(neoSession.baseUrl);

  if (
    parsed.protocol !== "https:" ||
    !parsed.hostname.endsWith("kotaksecurities.com")
  ) {
    throw new Error("Invalid Kotak API host");
  }

  return neoSession.baseUrl.replace(/\/+$/, "");
}

function formatDate(date) {
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: "Asia/Kolkata",
    year: "numeric",
    month: "2-digit",
    day: "2-digit"
  }).formatToParts(date);

  const values = {};

  for (const part of parts) {
    values[part.type] = part.value;
  }

  return `${values.year}-${values.month}-${values.day}`;
}

// =====================================
// HTTP REQUEST HELPER
// =====================================

async function fetchJson(url, options = {}) {
  const response = await fetch(url, {
    ...options,
    signal: AbortSignal.timeout(25000)
  });

  const result = await response.json().catch(() => ({}));

  if (!response.ok) {
    throw new Error(
      result.message ||
      result.emsg ||
      result.fault?.message ||
      `HTTP ${response.status}`
    );
  }

  if (
    result.status === "ERROR" ||
    result.status === "error" ||
    result.stat === "Not_Ok"
  ) {
    throw new Error(
      result.message ||
      result.emsg ||
      result.fault?.message ||
      "Kotak API error"
    );
  }

  return result;
}

// =====================================
// KOTAK LOGIN REQUEST
// =====================================

async function kotakRequest(url, headers, body) {
  const result = await fetchJson(url, {
    method: "POST",

    headers: {
      "Content-Type": "application/json",
      ...headers
    },

    body: JSON.stringify(body)
  });

  return result.data || result;
}

// =====================================
// KOTAK MARKET DATA REQUEST
// Quotes, Scrip Master, Historical Data
// =====================================

async function kotakMarketGet(url) {
  const accessToken = getAccessToken();

  if (!accessToken) {
    throw new Error("KOTAK_ACCESS_TOKEN missing");
  }

  return fetchJson(url, {
    method: "GET",

    headers: {
      Authorization: accessToken,
      "Content-Type": "application/json"
    }
  });
}

// =====================================
// KOTAK SESSION REQUEST
// For APIs requiring Trade Session
// =====================================

async function kotakSessionRequest(url, body) {
  if (!checkSession()) {
    throw new Error("Kotak session expired");
  }

  return fetchJson(url, {
    method: "POST",

    headers: {
      "Content-Type": "application/json",
      Auth: neoSession.tradeToken,
      Sid: neoSession.tradeSid,
      "neo-fin-key": NEO_FIN_KEY
    },

    body: JSON.stringify(body)
  });
}

// =====================================
// END OF PART 1
// =====================================

// DO NOT DEPLOY YET

// =====================================
// PART 2: KOTAK NEO AUTHENTICATION
// =====================================

// STATIC DASHBOARD

app.use(express.static(path.join(__dirname, "public")));

app.get("/", (req, res) => {
  res.sendFile(
    path.join(__dirname, "public", "index.html"),
    err => {
      if (err && !res.headersSent) {
        res.status(404).json({
          success: false,
          message: "Dashboard HTML not found"
        });
      }
    }
  );
});

// =====================================
// HEALTH CHECK
// =====================================

app.get("/api/health", (req, res) => {
  res.json({
    success: true,
    project: CONFIG.PROJECT,
    broker: CONFIG.BROKER,
    server: "Running",
    mode: CONFIG.MODE,
    realOrders: false,
    timestamp: new Date().toISOString()
  });
});

// =====================================
// KOTAK TOTP LOGIN
// =====================================

app.post("/api/kotak/login", async (req, res) => {
  try {
    const accessToken = getAccessToken();

    if (!accessToken) {
      return sendError(
        res,
        500,
        "KOTAK_ACCESS_TOKEN missing in Render"
      );
    }

    const mobileNumber =
      String(req.body.mobileNumber || "").trim();

    const ucc =
      String(req.body.ucc || "").trim();

    const totp =
      String(req.body.totp || "").trim();

    if (
      !mobileNumber ||
      !ucc ||
      !/^\d{6}$/.test(totp)
    ) {
      return sendError(
        res,
        400,
        "Valid mobile, UCC and 6-digit TOTP required"
      );
    }

    clearNeoSession();

    const result = await kotakRequest(
      `${BASE_LOGIN_URL}/tradeApiLogin`,
      {
        Authorization: accessToken,
        "neo-fin-key": NEO_FIN_KEY
      },
      {
        mobileNumber,
        ucc,
        totp
      }
    );

    if (!result.token || !result.sid) {
      return sendError(
        res,
        502,
        "Kotak View Session not returned"
      );
    }

    neoSession.viewToken = result.token;
    neoSession.viewSid = result.sid;

    res.json({
      success: true,
      message: "TOTP verified",
      nextStep: "MPIN_VALIDATION"
    });

  } catch (error) {
    console.error("[KOTAK LOGIN]", error.message);

    clearNeoSession();

    sendError(res, 401, error.message);
  }
});

// =====================================
// MPIN VALIDATION
// =====================================

app.post("/api/kotak/validate", async (req, res) => {
  try {
    const accessToken = getAccessToken();

    if (!accessToken) {
      return sendError(
        res,
        500,
        "Access token missing"
      );
    }

    const mpin =
      String(req.body.mpin || "").trim();

    if (!/^\d{6}$/.test(mpin)) {
      return sendError(
        res,
        400,
        "Enter valid 6-digit MPIN"
      );
    }

    if (
      !neoSession.viewToken ||
      !neoSession.viewSid
    ) {
      return sendError(
        res,
        401,
        "Complete TOTP login first"
      );
    }

    const result = await kotakRequest(
      `${BASE_LOGIN_URL}/tradeApiValidate`,
      {
        Authorization: accessToken,
        "neo-fin-key": NEO_FIN_KEY,
        sid: neoSession.viewSid,
        Auth: neoSession.viewToken
      },
      { mpin }
    );

    if (
      !result.token ||
      !result.sid ||
      !result.baseUrl
    ) {
      return sendError(
        res,
        502,
        "Kotak Trade Session incomplete"
      );
    }

    neoSession.tradeToken = result.token;
    neoSession.tradeSid = result.sid;
    neoSession.baseUrl = result.baseUrl;
    neoSession.authenticated = true;
    neoSession.createdAt = Date.now();

    neoSession.viewToken = null;
    neoSession.viewSid = null;

    res.json({
      success: true,
      authenticated: true,
      broker: CONFIG.BROKER,
      mode: CONFIG.MODE,
      realOrders: false
    });

  } catch (error) {
    console.error("[KOTAK MPIN]", error.message);

    clearNeoSession();

    sendError(res, 401, error.message);
  }
});

// =====================================
// LOGOUT
// =====================================

app.post("/api/kotak/logout", (req, res) => {
  clearNeoSession();

  res.json({
    success: true,
    message: "Local session cleared"
  });
});

// =====================================
// SESSION STATUS
// =====================================

app.get("/api/status", (req, res) => {
  res.json({
    success: true,
    authenticated: checkSession(),
    broker: CONFIG.BROKER,
    mode: CONFIG.MODE,
    realOrders: false
  });
});

// =====================================
// RECONNECT
// =====================================

app.post("/api/reconnect", (req, res) => {
  const authenticated = checkSession();

  res.json({
    success: true,
    authenticated,
    message: authenticated
      ? "Kotak session available"
      : "Please login again",
    realOrders: false
  });
});

// =====================================
// END OF PART 2
// =====================================

// DO NOT DEPLOY YET

// =====================================
// PART 3: SCRIP MASTER + LIVE MARKET DATA
// =====================================

// CSV PARSER

function parseCsvLine(line) {
  const result = [];
  let value = "";
  let quoted = false;

  for (let i = 0; i < line.length; i++) {
    const char = line[i];

    if (char === '"') {
      if (quoted && line[i + 1] === '"') {
        value += '"';
        i++;
      } else {
        quoted = !quoted;
      }
    } else if (char === "," && !quoted) {
      result.push(value.trim());
      value = "";
    } else {
      value += char;
    }
  }

  result.push(value.trim());
  return result;
}

function parseCsv(csv) {
  const lines = csv.split(/\r?\n/).filter(Boolean);

  if (lines.length < 2) return [];

  const headers = parseCsvLine(lines[0]);

  return lines.slice(1).map(line => {
    const values = parseCsvLine(line);
    const row = {};

    headers.forEach((header, index) => {
      row[header] = values[index] || "";
    });

    return row;
  });
}

// =====================================
// DOWNLOAD SCRIP MASTER CSV
// =====================================

async function downloadText(url) {
  const parsed = new URL(url);

  if (
    parsed.protocol !== "https:" ||
    parsed.hostname !== "lapi.kotaksecurities.com"
  ) {
    throw new Error("Untrusted Scrip Master URL");
  }

  const response = await fetch(url, {
    signal: AbortSignal.timeout(30000)
  });

  if (!response.ok) {
    throw new Error(
      `CSV download failed: ${response.status}`
    );
  }

  return response.text();
}

// =====================================
// SCRIP MASTER API
// =====================================

app.get("/api/instruments", async (req, res) => {
  try {
    if (!getAccessToken()) {
      return sendError(res, 500, "Access token missing");
    }

    if (!checkSession()) {
      return sendError(res, 401, "Please login first");
    }

    const master = await kotakMarketGet(
      safeBaseUrl() +
      "/script-details/1.0/masterscrip/file-paths"
    );

    const paths =
      master.data?.filesPaths ||
      master.filesPaths ||
      [];

    const nseUrl = paths.find(url =>
      /\/nse_cm(?:-v1)?\.csv$/i.test(url)
    );

    const bseUrl = paths.find(url =>
      /\/bse_cm(?:-v1)?\.csv$/i.test(url)
    );

    if (!nseUrl || !bseUrl) {
      return res.status(502).json({
        success: false,
        message: "NSE CM or BSE CM file not found"
      });
    }

    const [nseCsv, bseCsv] = await Promise.all([
      downloadText(nseUrl),
      downloadText(bseUrl)
    ]);

    const nseRows = parseCsv(nseCsv);
    const bseRows = parseCsv(bseCsv);

    function search(rows, terms, segment) {
      return rows.filter(row => {
        const text = Object.values(row)
          .join(" ")
          .toUpperCase();

        return terms.some(term =>
          text.includes(term)
        );
      }).slice(0, 25).map(row => ({
        exchange: segment,
        pSymbol: row.pSymbol || null,
        pExchSeg: row.pExchSeg || null,
        pTrdSymbol: row.pTrdSymbol || null,
        pInstType: row.pInstType || null,
        pDesc: row.pDesc || null,
        allColumns: row
      }));
    }

    res.json({
      success: true,
      message: "Scrip Master downloaded",
      candidates: {
        NIFTY: search(
          nseRows,
          ["NIFTY 50", "NIFTY50"],
          "nse_cm"
        ),

        BANKNIFTY: search(
          nseRows,
          ["NIFTY BANK", "BANKNIFTY"],
          "nse_cm"
        ),

        SENSEX: search(
          bseRows,
          ["SENSEX"],
          "bse_cm"
        )
      }
    });

  } catch (error) {
    console.error("[SCRIP MASTER]", error.message);

    res.status(502).json({
      success: false,
      message: error.message
    });
  }
});

// =====================================
// LIVE MARKET RESPONSE PARSER
// =====================================

function extractQuoteRows(result) {
  const data = result?.data ?? result;

  if (Array.isArray(data)) {
    return data;
  }

  if (Array.isArray(data?.quotes)) {
    return data.quotes;
  }

  if (Array.isArray(data?.data)) {
    return data.data;
  }

  if (data && typeof data === "object") {
    return Object.values(data).filter(
      item => item && typeof item === "object"
    );
  }

  return [];
}

function findQuoteValue(row, names) {
  for (const name of names) {
    if (row[name] !== undefined && row[name] !== null) {
      return row[name];
    }
  }

  return null;
}

// =====================================
// LIVE MARKET API
// =====================================

app.get("/api/markets", async (req, res) => {
  try {
    if (!checkSession()) {
      return res.json({
        success: true,
        markets: Object.entries(MARKET_CONFIG).map(
          ([symbol, config]) => ({
            symbol,
            name: config.name,
            ltp: null,
            dataStatus: "NOT_AUTHENTICATED"
          })
        )
      });
    }

    const symbols = Object.values(MARKET_CONFIG)
      .map(item => item.quoteSymbol)
      .join(",");

    const url =
      `${safeBaseUrl()}/script-details/1.0/quotes/neosymbol/` +
      `${encodeURIComponent(symbols)}/all`;

    const result = await kotakMarketGet(url);

    const rows = extractQuoteRows(result);

    const markets = Object.entries(MARKET_CONFIG).map(
      ([symbol, config]) => {
        const expected =
          config.quoteSymbol.split("|")[1].toUpperCase();

        const row = rows.find(item => {
          const possibleNames = [
            item.exchange_token,
            item.trading_symbol,
            item.trdSymbol,
            item.symbol,
            item.pSymbol,
            item.pTrdSymbol,
            item.display_name
          ];

          return possibleNames.some(value =>
            String(value || "").toUpperCase() === expected
          );
        });

        if (!row) {
          return {
            symbol,
            name: config.name,
            ltp: null,
            dataStatus: "NO_MATCH"
          };
        }

        const rawLtp = findQuoteValue(row, [
          "ltp",
          "last_price",
          "lastPrice",
          "last_traded_price",
          "lastTradedPrice"
        ]);

        const ltp = Number(rawLtp);

        if (!Number.isFinite(ltp) || ltp <= 0) {
          return {
            symbol,
            name: config.name,
            ltp: null,
            dataStatus: "INVALID_PRICE"
          };
        }

        const change = Number(
          findQuoteValue(row, [
            "change",
            "net_change"
          ]) || 0
        );

        const changePercent = Number(
          findQuoteValue(row, [
            "per_change",
            "change_percent",
            "changePercent"
          ]) || 0
        );

        const ohlc = row.ohlc || row.OHLC || {};

        return {
          symbol,
          name: config.name,
          ltp,
          change,
          changePercent,
          previousClose: Number(
            ohlc.close || row.previous_close || 0
          ),
          lastTickAt:
            row.lstup_time ||
            row.last_update_time ||
            null,
          dataStatus: "LIVE"
        };
      }
    );

    res.json({
      success: true,
      markets,
      diagnostic: {
        receivedRows: rows.length
      },
      timestamp: new Date().toISOString()
    });

  } catch (error) {
    console.error("[MARKET DATA]", error.message);

    res.status(502).json({
      success: false,
      message: error.message,
      markets: []
    });
  }
});

// =====================================
// HISTORICAL CANDLES
// =====================================

async function getCandles(market, interval) {
  const config = MARKET_CONFIG[market];

  if (!config) {
    throw new Error("Invalid market");
  }

  const historySymbol =
    process.env[config.historyEnv];

  if (
    !historySymbol ||
    !/^(nse_cm|nse_fo|bse_cm|bse_fo)\|[A-Za-z0-9_-]+$/.test(
      historySymbol
    )
  ) {
    throw new Error(
      `${config.historyEnv} is not configured with a verified instrument token`
    );
  }

  const now = new Date();

  const from = new Date(
    now.getTime() - 7 * 24 * 60 * 60 * 1000
  );

  const params = new URLSearchParams({
    neosymbol: historySymbol,
    fromdate: formatDate(from),
    todate: formatDate(now),
    interval
  });

  const result = await kotakMarketGet(
    `${safeBaseUrl()}/market-data/1.0/historical/details?${params}`
  );

  const data = result.data || result;

  const rows =
    data.candles ||
    data.data ||
    [];

  return rows
    .filter(row =>
      Array.isArray(row) && row.length >= 6
    )
    .map(row => {
      const timestamp = new Date(
        String(row[0]).replace(
          /([+-]\d{2})(\d{2})$/,
          "$1:$2"
        )
      ).getTime();

      return {
        time: Math.floor(timestamp / 1000),
        open: Number(row[1]),
        high: Number(row[2]),
        low: Number(row[3]),
        close: Number(row[4]),
        volume: Number(row[5] || 0)
      };
    })
    .filter(candle =>
      Number.isFinite(candle.time) &&
      Number.isFinite(candle.open) &&
      Number.isFinite(candle.high) &&
      Number.isFinite(candle.low) &&
      Number.isFinite(candle.close)
    );
}

// =====================================
// CANDLE API
// =====================================

app.get("/api/candles", async (req, res) => {
  try {
    if (!checkSession()) {
      return sendError(
        res,
        401,
        "Kotak session not authenticated"
      );
    }

    const market = String(
      req.query.market || "NIFTY"
    ).toUpperCase();

    const interval = String(
      req.query.interval || "1"
    );

    if (!INTERVAL_MAP[interval]) {
      return sendError(res, 400, "Invalid interval");
    }

    const candles = await getCandles(
      market,
      INTERVAL_MAP[interval]
    );

    res.json({
      success: true,
      market,
      interval,
      candles
    });

  } catch (error) {
    console.error("[CANDLES]", error.message);

    res.status(502).json({
      success: false,
      candles: [],
      message: error.message
    });
  }
});

// =====================================
// END OF PART 3
// =====================================

// DO NOT DEPLOY YET

// =====================================
// PART 4: ADVANCED COMBINED STRATEGY
// =====================================

// =====================================
// EMA CALCULATION
// =====================================

function calculateEma(values, period) {
  if (values.length < period) return null;

  const multiplier = 2 / (period + 1);

  let ema = values
    .slice(0, period)
    .reduce((a, b) => a + b, 0) / period;

  for (let i = period; i < values.length; i++) {
    ema =
      (values[i] - ema) * multiplier + ema;
  }

  return ema;
}

// =====================================
// RSI CALCULATION
// =====================================

function calculateRsi(values, period = 14) {
  if (values.length <= period) return null;

  let gains = 0;
  let losses = 0;

  for (let i = 1; i <= period; i++) {
    const change = values[i] - values[i - 1];

    if (change > 0) {
      gains += change;
    } else {
      losses -= change;
    }
  }

  let avgGain = gains / period;
  let avgLoss = losses / period;

  for (let i = period + 1; i < values.length; i++) {
    const change = values[i] - values[i - 1];

    avgGain =
      (avgGain * (period - 1) +
        Math.max(change, 0)) / period;

    avgLoss =
      (avgLoss * (period - 1) +
        Math.max(-change, 0)) / period;
  }

  if (avgLoss === 0) return 100;
  if (avgGain === 0) return 0;

  const rs = avgGain / avgLoss;

  return 100 - 100 / (1 + rs);
}

// =====================================
// MACD CALCULATION
// =====================================

function calculateMacd(values) {
  if (values.length < 35) return null;

  const fast = [];
  const slow = [];

  for (let i = 0; i < values.length; i++) {
    const slice = values.slice(0, i + 1);

    fast.push(calculateEma(slice, 12));
    slow.push(calculateEma(slice, 26));
  }

  const macdValues = fast.map((value, index) =>
    value === null || slow[index] === null
      ? null
      : value - slow[index]
  );

  const valid = macdValues.filter(
    value => value !== null
  );

  if (valid.length < 9) return null;

  const signal = calculateEma(valid, 9);
  const macd = valid[valid.length - 1];

  if (signal === null) return null;

  return {
    macd,
    signal,
    histogram: macd - signal
  };
}

// =====================================
// ATR CALCULATION
// =====================================

function calculateAtr(candles, period = 14) {
  if (candles.length <= period) return null;

  const ranges = [];

  for (let i = 1; i < candles.length; i++) {
    const current = candles[i];
    const previous = candles[i - 1];

    ranges.push(
      Math.max(
        current.high - current.low,
        Math.abs(current.high - previous.close),
        Math.abs(current.low - previous.close)
      )
    );
  }

  const recent = ranges.slice(-period);

  return recent.reduce(
    (a, b) => a + b,
    0
  ) / period;
}

// =====================================
// CANDLE ANALYSIS
// =====================================

function analyzeCandles(candles) {
  if (!Array.isArray(candles) || candles.length < 50) {
    return {
      ready: false,
      trend: "WAITING",
      reason: "At least 50 candles required"
    };
  }

  const closes = candles.map(c => c.close);

  const ema9 = calculateEma(closes, 9);
  const ema21 = calculateEma(closes, 21);
  const rsi = calculateRsi(closes, 14);
  const macd = calculateMacd(closes);
  const atr = calculateAtr(candles, 14);

  if (
    ema9 === null ||
    ema21 === null ||
    rsi === null ||
    !macd ||
    atr === null
  ) {
    return {
      ready: false,
      trend: "WAITING",
      reason: "Indicator calculation incomplete"
    };
  }

  const close = closes[closes.length - 1];

  const bullish =
    close > ema9 &&
    ema9 > ema21 &&
    rsi >= 50 &&
    rsi <= 70 &&
    macd.histogram > 0 &&
    macd.macd > macd.signal;

  const bearish =
    close < ema9 &&
    ema9 < ema21 &&
    rsi >= 30 &&
    rsi <= 50 &&
    macd.histogram < 0 &&
    macd.macd < macd.signal;

  let trend = "SIDEWAYS";

  if (bullish) trend = "BULLISH";
  if (bearish) trend = "BEARISH";

  return {
    ready: true,
    trend,

    close: Number(close.toFixed(2)),
    ema9: Number(ema9.toFixed(2)),
    ema21: Number(ema21.toFixed(2)),
    rsi: Number(rsi.toFixed(2)),
    macd: Number(macd.macd.toFixed(4)),
    macdSignal: Number(macd.signal.toFixed(4)),
    histogram: Number(macd.histogram.toFixed(4)),
    atr: Number(atr.toFixed(2))
  };
}

// =====================================
// MULTI-TIMEFRAME SIGNAL ENGINE
// =====================================

app.get("/api/signals", async (req, res) => {
  try {
    if (!checkSession()) {
      return sendError(
        res,
        401,
        "Please login first"
      );
    }

    const signals = {};

    const intervals = {
      "1m": "1min",
      "5m": "5min",
      "15m": "15min"
    };

    for (const market of Object.keys(MARKET_CONFIG)) {
      const entries = await Promise.all(
        Object.entries(intervals).map(
          async ([key, interval]) => {
            try {
              const candles = await getCandles(
                market,
                interval
              );

              return [
                key,
                analyzeCandles(candles)
              ];

            } catch (error) {
              return [
                key,
                {
                  ready: false,
                  trend: "WAITING",
                  reason: error.message
                }
              ];
            }
          }
        )
      );

      const timeframes = Object.fromEntries(entries);

      const results = Object.values(timeframes);

      const allReady = results.every(
        item => item.ready
      );

      const bullish =
        allReady &&
        results.every(
          item => item.trend === "BULLISH"
        );

      const bearish =
        allReady &&
        results.every(
          item => item.trend === "BEARISH"
        );

      let action = "WAIT";

      let reason =
        "Timeframe confirmation incomplete";

      if (bullish) {
        action = "BUY";
        reason =
          "All timeframes confirm bullish trend";

      } else if (bearish) {
        action = "SELL";
        reason =
          "All timeframes confirm bearish trend";

      } else if (allReady) {
        reason =
          "Indicators do not fully agree";
      }

      const base = timeframes["1m"];

      let entry = null;
      let stopLoss = null;
      let target = null;

      if (
        action !== "WAIT" &&
        base.ready &&
        base.atr > 0
      ) {
        entry = base.close;

        const risk = base.atr * 1.5;

        stopLoss = Number((
          action === "BUY"
            ? entry - risk
            : entry + risk
        ).toFixed(2));

        target = Number((
          action === "BUY"
            ? entry + risk * 3
            : entry - risk * 3
        ).toFixed(2));
      }

      signals[market] = {
        ready: allReady,
        action,

        trend:
          action === "BUY"
            ? "BULLISH"
            : action === "SELL"
              ? "BEARISH"
              : "WAITING",

        reason,
        entry,
        stopLoss,
        target,

        riskReward:
          action === "WAIT"
            ? null
            : "1:2",

        timeframes
      };
    }

        processSignalAlerts(signals);

    res.json({
      success: true,
      strategy: "ADVANCED_COMBINED",
      signals,
      mode: CONFIG.MODE,
      realOrders: false,
      timestamp: new Date().toISOString()
    });

  } catch (error) {
    console.error(
      "[ADVANCED SIGNALS]",
      error.message
    );

    sendError(res, 502, error.message);
  }
});

// =====================================
// END OF PART 4
// =====================================

// DO NOT DEPLOY YET

// =====================================
// PART 5: LIVE MARKET CHAT & ALERTS
// =====================================

const liveClients = new Set();

const marketChat = [];
const signalHistory = [];

let lastAlertState = {};

// =====================================
// ADD CHAT MESSAGE
// =====================================

function addChatMessage(type, message, data = {}) {
  const item = {
    id: Date.now() + Math.random(),
    type,
    message: String(message).slice(0, 500),
    data,
    time: new Date().toISOString()
  };

  marketChat.unshift(item);

  if (marketChat.length > 200) {
    marketChat.length = 200;
  }

  broadcastLiveEvent("chat", item);

  return item;
}

// =====================================
// BROADCAST LIVE EVENT
// =====================================

function broadcastLiveEvent(event, data) {
  const payload =
    `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;

  for (const client of liveClients) {
    try {
      client.write(payload);
    } catch (error) {
      liveClients.delete(client);
    }
  }
}

// =====================================
// LIVE STREAM
// =====================================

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

  res.flushHeaders();

  liveClients.add(res);

  res.write(
    `event: connected\ndata: ${JSON.stringify({
      success: true,
      message: "AARADHYA LIVE STREAM CONNECTED",
      time: new Date().toISOString()
    })}\n\n`
  );

  const heartbeat = setInterval(() => {
    try {
      res.write(
        `: heartbeat ${Date.now()}\n\n`
      );
    } catch (error) {
      clearInterval(heartbeat);
      liveClients.delete(res);
    }
  }, 20000);

  req.on("close", () => {
    clearInterval(heartbeat);
    liveClients.delete(res);
  });
});

// =====================================
// MARKET CHAT HISTORY
// =====================================

app.get("/api/chat", (req, res) => {
  const limit = Math.min(
    Math.max(Number(req.query.limit) || 50, 1),
    100
  );

  res.json({
    success: true,
    messages: marketChat.slice(0, limit)
  });
});

// =====================================
// ADD DASHBOARD CHAT MESSAGE
// =====================================

app.post("/api/chat", (req, res) => {
  const message =
    String(req.body.message || "").trim();

  if (!message) {
    return sendError(
      res,
      400,
      "Message is required"
    );
  }

  if (message.length > 300) {
    return sendError(
      res,
      400,
      "Message is too long"
    );
  }

  const item = addChatMessage(
    "USER",
    message
  );

  res.json({
    success: true,
    message: item
  });
});

// =====================================
// SIGNAL HISTORY
// =====================================

app.post("/api/signal-history", (req, res) => {
  const signal = req.body;

  if (!signal || typeof signal !== "object") {
    return sendError(
      res,
      400,
      "Invalid signal data"
    );
  }

  const item = {
    id: Date.now(),

    market: String(
      signal.market || "UNKNOWN"
    ),

    signal: String(
      signal.signal || "WAIT"
    ),

    timeframe: String(
      signal.timeframe || "UNKNOWN"
    ),

    price: Number(signal.price) || 0,

    time: new Date().toISOString()
  };

  signalHistory.unshift(item);

  if (signalHistory.length > 200) {
    signalHistory.length = 200;
  }

  broadcastLiveEvent("signal", item);

  res.json({
    success: true,
    item
  });
});

// =====================================
// GET SIGNAL HISTORY
// =====================================

app.get("/api/signal-history", (req, res) => {
  res.json({
    success: true,
    history: signalHistory.slice(0, 100)
  });
});

// =====================================
// AUTOMATIC MARKET ALERT
// =====================================

function sendMarketAlert(market, signal, price) {
  const direction =
    String(signal || "WAIT").toUpperCase();

  if (!["BUY", "SELL", "WAIT"].includes(direction)) {
    return null;
  }

  const message =
    `${market}: ${direction} signal at ${Number(price) || 0}`;

  const item = addChatMessage(
    "MARKET_ALERT",
    message,
    {
      market,
      signal: direction,
      price: Number(price) || 0
    }
  );

  return item;
}

// =====================================
// AUTOMATIC SIGNAL CHANGE DETECTION
// =====================================


function processSignalAlerts(signals) {
  for (const [market, result] of Object.entries(signals)) {
    if (!result || !result.ready) {
      continue;
    }

    const currentAction = result.action || "WAIT";
    const previousAction = lastAlertState[market];

    if (previousAction === undefined) {
      lastAlertState[market] = currentAction;
      continue;
    }

    if (previousAction === currentAction) {
      continue;
    }

    lastAlertState[market] = currentAction;

    const price = Number(result.entry || 0);

    const historyItem = {
      id: Date.now() + Math.random(),
      market,
      signal: currentAction,
      timeframe: "1m+5m+15m",
      price,
      time: new Date().toISOString()
    };

    if (currentAction === "BUY" || currentAction === "SELL") {
      sendMarketAlert(market, currentAction, price);
    } else if (previousAction === "BUY" || previousAction === "SELL") {
      addChatMessage(
        "MARKET_ALERT",
        `${market}: Signal changed to WAIT`,
        { market, signal: "WAIT", price }
      );
    }

    signalHistory.unshift(historyItem);

    if (signalHistory.length > 200) {
      signalHistory.length = 200;
    }

    broadcastLiveEvent("signal", historyItem);
  }
}


    const currentAction = result.action || "WAIT";

    const previousAction = lastAlertState[market];

    if (previousAction !== currentAction) {
      lastAlertState[market] = currentAction;

      const price = Number(result.entry || 0);

      sendMarketAlert(
        market,
        currentAction,
        price
      );

      const historyItem = {
        id: Date.now() + Math.random(),
        market,
        signal: currentAction,
        timeframe: "1m+5m+15m",
        price,
        time: new Date().toISOString()
      };

      signalHistory.unshift(historyItem);

      if (signalHistory.length > 200) {
        signalHistory.length = 200;
      }

      broadcastLiveEvent(
        "signal",
        historyItem
      );
    }
  }
}

// =====================================
// END OF PART 5
// =====================================

// DO NOT DEPLOY YET

// =====================================
// PART 6: PAPER TRADING SYSTEM
// =====================================

const paperAccount = {
  balance: Number(CONFIG.PAPER_BALANCE) || 50000,
  positions: {},
  history: [],
  realizedPnl: 0
};

// =====================================
// PAPER ACCOUNT SUMMARY
// =====================================

function getPaperSummary() {
  let invested = 0;
  let unrealizedPnl = 0;

  for (const position of Object.values(paperAccount.positions)) {
    invested += position.quantity * position.averagePrice;
  }

  return {
    balance: Number(paperAccount.balance.toFixed(2)),
    invested: Number(invested.toFixed(2)),
    realizedPnl: Number(paperAccount.realizedPnl.toFixed(2)),
    positions: paperAccount.positions,
    history: paperAccount.history.slice(0, 100)
  };
}

// =====================================
// GET PAPER ACCOUNT
// =====================================

app.get("/api/paper", (req, res) => {
  res.json({
    success: true,
    mode: "PAPER_TRADING_ONLY",
    realOrdersEnabled: false,
    account: getPaperSummary()
  });
});

// =====================================
// GET PAPER TRADE HISTORY
// =====================================

app.get("/api/paper/history", (req, res) => {
  res.json({
    success: true,
    history: paperAccount.history.slice(0, 100)
  });
});

// =====================================
// PAPER BUY / SELL
// =====================================

app.post("/api/paper", (req, res) => {
  const market = String(
    req.body.market || ""
  ).toUpperCase();

  const side = String(
    req.body.side || ""
  ).toUpperCase();

  const quantity = Number(req.body.quantity);
  const price = Number(req.body.price);

  if (!MARKET_CONFIG[market]) {
    return sendError(
      res,
      400,
      "Invalid market"
    );
  }

  if (!["BUY", "SELL"].includes(side)) {
    return sendError(
      res,
      400,
      "Side must be BUY or SELL"
    );
  }

  if (
    !Number.isSafeInteger(quantity) ||
    quantity <= 0 ||
    quantity > 100000
  ) {
    return sendError(
      res,
      400,
      "Invalid quantity"
    );
  }

  if (
    !Number.isFinite(price) ||
    price <= 0 ||
    price > 100000000
  ) {
    return sendError(
      res,
      400,
      "Invalid price"
    );
  }

  const value = quantity * price;

  if (!Number.isFinite(value)) {
    return sendError(
      res,
      400,
      "Invalid trade value"
    );
  }

  let position = paperAccount.positions[market];

  if (side === "BUY") {
    if (value > paperAccount.balance) {
      return sendError(
        res,
        400,
        "Insufficient paper balance"
      );
    }

    if (!position) {
      position = {
        quantity: 0,
        averagePrice: 0
      };

      paperAccount.positions[market] = position;
    }

    const oldCost =
      position.quantity * position.averagePrice;

    const newQuantity =
      position.quantity + quantity;

    position.averagePrice =
      (oldCost + value) / newQuantity;

    position.quantity = newQuantity;

    paperAccount.balance -= value;
  }

  if (side === "SELL") {
    if (!position || position.quantity < quantity) {
      return sendError(
        res,
        400,
        "Insufficient paper position"
      );
    }

    const realized =
      (price - position.averagePrice) * quantity;

    paperAccount.realizedPnl += realized;
    paperAccount.balance += value;

    position.quantity -= quantity;

    if (position.quantity === 0) {
      delete paperAccount.positions[market];
    }
  }

  const trade = {
    id: Date.now() + Math.random(),
    market,
    side,
    quantity,
    price,
    value,
    time: new Date().toISOString(),
    mode: "PAPER"
  };

  paperAccount.history.unshift(trade);

  if (paperAccount.history.length > 500) {
    paperAccount.history.length = 500;
  }

  addChatMessage(
    "PAPER_TRADE",
    `${side} ${quantity} ${market} @ ${price}`,
    trade
  );

  res.json({
    success: true,
    message: "Paper trade completed",
    trade,
    account: getPaperSummary()
  });
});

// =====================================
// RESET PAPER ACCOUNT
// =====================================

app.post("/api/paper/reset", (req, res) => {
  paperAccount.balance =
    Number(CONFIG.PAPER_BALANCE) || 50000;

  paperAccount.positions = {};
  paperAccount.history = [];
  paperAccount.realizedPnl = 0;

  addChatMessage(
    "SYSTEM",
    "Paper trading account has been reset"
  );

  res.json({
    success: true,
    message: "Paper account reset",
    account: getPaperSummary()
  });
});

// =====================================
// REAL ORDER BLOCK
// =====================================

app.post("/api/order", (req, res) => {
  return res.status(403).json({
    success: false,
    mode: "PAPER_TRADING_ONLY",
    realOrdersEnabled: false,
    message: "REAL TRADING IS DISABLED"
  });
});

// =====================================
// 404 HANDLER
// =====================================

app.use((req, res) => {
  res.status(404).json({
    success: false,
    error: "API endpoint not found",
    path: req.path
  });
});

// =====================================
// GLOBAL ERROR HANDLER
// =====================================

app.use((err, req, res, next) => {
  console.error(
    "SERVER ERROR:",
    err.message
  );

  if (res.headersSent) {
    return next(err);
  }

  res.status(500).json({
    success: false,
    error: "Internal server error"
  });
});

// =====================================
// START SERVER
// =====================================

app.listen(PORT, () => {
  console.log("================================");
  console.log("AARADHYA TRADING BOT V20");
  console.log("Broker: Kotak Neo");
  console.log("Mode: PAPER_TRADING_ONLY");
  console.log("Real orders: DISABLED");
  console.log("Server running on port:", PORT);
  console.log("================================");
});

// =====================================
// END OF SERVER.JS
// =====================================
