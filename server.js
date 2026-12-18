"use strict";

require("dotenv").config();

const express = require("express");
const path = require("path");

const app = express();
app.disable("x-powered-by");
app.use(express.json({ limit: "20kb" }));
app.use(express.static(path.join(__dirname, "public")));

const PORT = process.env.PORT || 3000;
const BASE_LOGIN_URL = "https://mis.kotaksecurities.com/login/1.0";
const NEO_FIN_KEY = "neotradeapi";

const CONFIG = {
  PROJECT: "AARADHYA TRADING BOT V20",
  BROKER: "Kotak Neo",
  MODE: "PAPER_TRADING_ONLY",
  REAL_ORDERS: false,
  SESSION_TIMEOUT: 12 * 60 * 60 * 1000,
  PAPER_BALANCE: 50000,
  API_MIN_GAP_MS: 1200,
  API_MAX_RETRIES: 2,
  API_RETRY_BASE_MS: 3000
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

const CACHE_TTL = {
  "1min": 60000,
  "5min": 120000,
  "15min": 300000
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

const paperAccount = {
  balance: CONFIG.PAPER_BALANCE,
  positions: {},
  history: [],
  realizedPnl: 0
};

const liveClients = new Set();
const marketChat = [];
const signalHistory = [];
const lastAlertState = {};

const candleCache = new Map();
const candleInflight = new Map();
const signalInflight = new Map();
const marketCache = {
  value: null,
  expiresAt: 0
};

let apiQueue = Promise.resolve();
let lastApiStart = 0;
let apiCooldownUntil = 0;

function sendError(res, status, message) {
  return res.status(status).json({
    success: false,
    message
  });
}

function getAccessToken() {
  return process.env.KOTAK_ACCESS_TOKEN || "";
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

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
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
// KOTAK API REQUEST QUEUE
// =====================================

function queuedKotakRequest(task) {
  const run = apiQueue.then(async () => {
    const waitForCooldown = Math.max(
      0,
      apiCooldownUntil - Date.now()
    );

    if (waitForCooldown) {
      await sleep(waitForCooldown);
    }

    const gap = Math.max(
      0,
      CONFIG.API_MIN_GAP_MS - (Date.now() - lastApiStart)
    );

    if (gap) {
      await sleep(gap);
    }

    lastApiStart = Date.now();

    return task();
  });

  apiQueue = run.catch(() => {});

  return run;
}

function retryAfterMs(headers) {
  const retryAfter = headers?.get?.("retry-after");

  if (retryAfter) {
    const seconds = Number(retryAfter);

    if (Number.isFinite(seconds)) {
      return Math.max(1000, seconds * 1000);
    }

    const date = Date.parse(retryAfter);

    if (Number.isFinite(date)) {
      return Math.max(1000, date - Date.now());
    }
  }

  const reset = headers?.get?.("x-ratelimit-reset");

  if (reset) {
    const n = Number(reset);

    if (Number.isFinite(n)) {
      return Math.max(
        1000,
        n > 1000000000
          ? n * 1000 - Date.now()
          : n * 1000
      );
    }
  }

  return 30000;
}

async function fetchJson(url, options = {}) {
  const response = await fetch(url, {
    ...options,
    signal: AbortSignal.timeout(25000)
  });

  const rawText = await response.text();

  let result = {};

  try {
    result = rawText ? JSON.parse(rawText) : {};
  } catch {
    result = {
      rawResponse: rawText.slice(0, 1000)
    };
  }

  const statusText = String(
    result.status || result.stat || ""
  ).toLowerCase();

  if (
    !response.ok ||
    ["error", "not_ok"].includes(statusText)
  ) {
    const message =
      result.message ||
      result.emsg ||
      result.fault?.message ||
      `HTTP ${response.status}`;

    const error = new Error(message);

    error.httpStatus = response.status;
    error.apiResponse = result;
    error.retryAfterMs = retryAfterMs(response.headers);

    throw error;
  }

  return result;
}

async function kotakMarketGet(url) {
  const accessToken = getAccessToken();

  if (!accessToken) {
    throw new Error("KOTAK_ACCESS_TOKEN missing in Render");
  }

  return queuedKotakRequest(async () => {
    let lastError;

    for (
      let attempt = 0;
      attempt <= CONFIG.API_MAX_RETRIES;
      attempt++
    ) {
      try {
        return await fetchJson(url, {
          method: "GET",
          headers: {
            Authorization: accessToken,
            "Content-Type": "application/json",
            Accept: "application/json"
          }
        });
      } catch (error) {
        lastError = error;

        if (
          error.httpStatus === 429 ||
          /too many request/i.test(error.message)
        ) {
          const delay =
            error.retryAfterMs ||
            CONFIG.API_RETRY_BASE_MS * Math.pow(2, attempt);

          apiCooldownUntil = Math.max(
            apiCooldownUntil,
            Date.now() + delay
          );

          if (attempt < CONFIG.API_MAX_RETRIES) {
            await sleep(delay);
            continue;
          }
        } else {
          throw error;
        }
      }
    }

    throw lastError || new Error("Kotak API request failed");
  });
}

async function kotakRequest(url, headers, body) {
  const result = await fetchJson(url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Accept: "application/json",
      ...headers
    },
    body: JSON.stringify(body)
  });

  return result.data || result;
}

function kotakSessionRequest(url, body) {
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
// DASHBOARD
// =====================================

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
// KOTAK LOGIN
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
      return sendError(res, 500, "Access token missing");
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

    candleCache.clear();
    candleInflight.clear();
    marketCache.value = null;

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
// LOGOUT AND STATUS
// =====================================

app.post("/api/kotak/logout", (req, res) => {
  clearNeoSession();
  candleCache.clear();
  marketCache.value = null;

  res.json({
    success: true,
    message: "Local session cleared"
  });
});

app.get("/api/status", (req, res) => {
  res.json({
    success: true,
    authenticated: checkSession(),
    broker: CONFIG.BROKER,
    mode: CONFIG.MODE,
    realOrders: false
  });
});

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
// CSV PARSER
// =====================================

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
// SCRIP MASTER DOWNLOAD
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
// INSTRUMENT SEARCH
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

    const normalize = value =>
      String(value || "")
        .trim()
        .toUpperCase()
        .replace(/\s+/g, " ");

    function info(row, exchange) {
      return {
        exchange,
        pSymbol: row.pSymbol || null,
        pExchSeg: row.pExchSeg || null,
        pTrdSymbol: row.pTrdSymbol || null,
        pSymbolName: row.pSymbolName || null,
        pInstType: row.pInstType || null,
        pDesc: row.pDesc || null,
        allColumns: row
      };
    }

    function exact(rows, exchange, names) {
      return rows
        .filter(row => [
          row.pTrdSymbol,
          row.pSymbolName,
          row.pDesc
        ].map(normalize).some(value =>
          names.includes(value)
        ))
        .map(row => info(row, exchange));
    }

    function related(rows, terms, exchange) {
      return rows
        .filter(row => [
          row.pTrdSymbol,
          row.pSymbolName,
          row.pDesc
        ].map(normalize).some(value =>
          terms.some(term => value.includes(term))
        ))
        .slice(0, 30)
        .map(row => info(row, exchange));
    }

    res.json({
      success: true,
      message: "Scrip Master downloaded and exact index search completed",

      masterInfo: {
        nseRows: nseRows.length,
        bseRows: bseRows.length
      },

      candidates: {
        NIFTY: exact(
          nseRows,
          "nse_cm",
          ["NIFTY", "NIFTY 50", "NIFTY50"]
        ),

        BANKNIFTY: exact(
          nseRows,
          "nse_cm",
          ["BANKNIFTY", "NIFTY BANK"]
        ),

        SENSEX: exact(
          bseRows,
          "bse_cm",
          ["SENSEX"]
        )
      },

      diagnostic: {
        NIFTY_RELATED: related(
          nseRows,
          ["NIFTY"],
          "nse_cm"
        ),

        BANKNIFTY_RELATED: related(
          nseRows,
          ["BANKNIFTY", "NIFTY BANK"],
          "nse_cm"
        ),

        SENSEX_RELATED: related(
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
// LIVE MARKET DATA
// =====================================

function extractQuoteRows(result) {
  const data = result?.data ?? result;

  if (Array.isArray(data)) return data;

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
    if (
      row[name] !== undefined &&
      row[name] !== null &&
      row[name] !== ""
    ) {
      return row[name];
    }
  }

  return null;
}

function normalizeQuoteTimestamp(value) {
  if (
    value === null ||
    value === undefined ||
    value === ""
  ) {
    return null;
  }

  let timestamp;

  if (
    typeof value === "number" ||
    /^\d+(\.\d+)?$/.test(String(value).trim())
  ) {
    const numeric = Number(value);

    timestamp = numeric < 100000000000
      ? numeric * 1000
      : numeric;
  } else {
    timestamp = Date.parse(String(value));
  }

  if (!Number.isFinite(timestamp)) return null;

  if (
    timestamp < Date.UTC(2000, 0, 1) ||
    timestamp > Date.now() + 300000
  ) {
    return null;
  }

  return new Date(timestamp).toISOString();
}

async function loadMarkets() {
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

      const row = rows.find(item => [
        item.exchange_token,
        item.trading_symbol,
        item.trdSymbol,
        item.symbol,
        item.pSymbol,
        item.pTrdSymbol,
        item.display_name,
        item.name
      ].some(value =>
        String(value || "").trim().toUpperCase() === expected
      ));

      if (!row) {
        return {
          symbol,
          name: config.name,
          ltp: null,
          lastTickAt: null,
          dataStatus: "NO_MATCH"
        };
      }

      const ltp = Number(findQuoteValue(row, [
        "ltp",
        "last_price",
        "lastPrice",
        "last_traded_price",
        "lastTradedPrice"
      ]));

      if (!Number.isFinite(ltp) || ltp <= 0) {
        return {
          symbol,
          name: config.name,
          ltp: null,
          lastTickAt: null,
          dataStatus: "INVALID_PRICE"
        };
      }

      const rawTimestamp = findQuoteValue(row, [
        "lstup_time",
        "last_update_time",
        "lastUpdateTime",
        "lastTradedTime",
        "exchange_timestamp",
        "timestamp"
      ]);

      const lastTickAt =
        normalizeQuoteTimestamp(rawTimestamp);

      const tickAge = lastTickAt
        ? Date.now() - Date.parse(lastTickAt)
        : null;

      const ohlc = row.ohlc || row.OHLC || {};

      return {
        symbol,
        name: config.name,
        ltp,
        change: Number(
          findQuoteValue(row, ["change", "net_change"]) || 0
        ),
        changePercent: Number(
          findQuoteValue(row, [
            "per_change",
            "change_percent",
            "changePercent"
          ]) || 0
        ),
        previousClose: Number(
          ohlc.close || row.previous_close || 0
        ),
        lastTickAt,
        tickAgeMs: tickAge,
        dataStatus:
          tickAge === null
            ? "TIMESTAMP_UNVERIFIED"
            : tickAge <= 300000
              ? "LIVE"
              : "STALE"
      };
    }
  );

  return {
    markets,
    receivedRows: rows.length
  };
}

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
            lastTickAt: null,
            dataStatus: "NOT_AUTHENTICATED"
          })
        )
      });
    }

    if (
      marketCache.value &&
      Date.now() < marketCache.expiresAt
    ) {
      return res.json({
        ...marketCache.value,
        cached: true
      });
    }

    const data = await loadMarkets();

    const response = {
      success: true,
      ...data,
      diagnostic: {
        timestampValidation: true,
        liveThresholdMs: 300000
      },
      timestamp: new Date().toISOString(),
      mode: CONFIG.MODE,
      realOrders: false
    };

    marketCache.value = response;
    marketCache.expiresAt = Date.now() + 5000;

    res.json(response);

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

function parseCandleTimestamp(value) {
  const normalized = String(value).replace(
    /([+-]\d{2})(\d{2})$/,
    "$1:$2"
  );

  const timestamp = Date.parse(normalized);

  return Number.isFinite(timestamp)
    ? Math.floor(timestamp / 1000)
    : null;
}

function getHistorySymbol(market) {
  const config = MARKET_CONFIG[market];

  if (!config) {
    throw new Error("Invalid market");
  }

  const value = String(
    process.env[config.historyEnv] || ""
  ).trim();

  if (
    !/^(nse_cm|nse_fo|bse_cm|bse_fo)\|[A-Za-z0-9_-]+$/.test(value)
  ) {
    throw new Error(
      `${config.historyEnv} is missing or invalid`
    );
  }

  return value;
}

async function getCandles(market, interval) {
  if (!checkSession()) {
    throw new Error("Kotak session not authenticated");
  }

  const historySymbol = getHistorySymbol(market);
  const cacheKey = `${market}|${historySymbol}|${interval}`;

  const cached = candleCache.get(cacheKey);

  if (
    cached &&
    Date.now() - cached.savedAt <
      (CACHE_TTL[interval] || 60000)
  ) {
    return cached.candles;
  }

  if (candleInflight.has(cacheKey)) {
    return candleInflight.get(cacheKey);
  }

  const requestPromise = (async () => {
    const now = new Date();

    const from = new Date(
      now.getTime() - 7 * 24 * 60 * 60 * 1000
    );

    const query = new URLSearchParams({
      neosymbol: historySymbol,
      fromdate: formatDate(from),
      todate: formatDate(now),
      interval
    });

    const requestUrl =
      `${safeBaseUrl()}/market-data/1.0/historical/details?` +
      query.toString();

    try {
      const result = await kotakMarketGet(requestUrl);

      const rows =
        result?.data?.candles ||
        result?.candles ||
        [];

      if (!Array.isArray(rows)) {
        throw new Error("Unexpected historical candle response");
      }

      const candles = rows
        .filter(row =>
          Array.isArray(row) && row.length >= 6
        )
        .map(row => ({
          time: parseCandleTimestamp(row[0]),
          open: Number(row[1]),
          high: Number(row[2]),
          low: Number(row[3]),
          close: Number(row[4]),
          volume: Number(row[5] || 0)
        }))
        .filter(c =>
          c.time !== null &&
          [c.open, c.high, c.low, c.close].every(
            n => Number.isFinite(n) && n > 0
          )
        );

      candles.sort((a, b) => a.time - b.time);

      candleCache.set(cacheKey, {
        candles,
        savedAt: Date.now()
      });

      return candles;

    } catch (error) {
      console.error("[HISTORICAL API]", {
        market,
        interval,
        neosymbol: historySymbol,
        httpStatus: error.httpStatus || null,
        message: error.message,
        apiResponse: error.apiResponse || null
      });

      throw new Error(
        `Historical API ${market} ${interval}: ${error.message}`
      );

    } finally {
      candleInflight.delete(cacheKey);
    }
  })();

  candleInflight.set(cacheKey, requestPromise);

  return requestPromise;
}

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

    const intervalKey = String(
      req.query.interval || "1"
    );

    if (!MARKET_CONFIG[market]) {
      return sendError(res, 400, "Invalid market");
    }

    if (!INTERVAL_MAP[intervalKey]) {
      return sendError(res, 400, "Invalid interval");
    }

    const candles = await getCandles(
      market,
      INTERVAL_MAP[intervalKey]
    );

    res.json({
      success: true,
      market,
      interval: intervalKey,
      candleCount: candles.length,
      candles,
      cached: true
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
// INDICATORS
// =====================================

function calculateEma(values, period) {
  if (values.length < period) return null;

  const multiplier = 2 / (period + 1);

  let ema = values
    .slice(0, period)
    .reduce((a, b) => a + b, 0) / period;

  for (let i = period; i < values.length; i++) {
    ema = (values[i] - ema) * multiplier + ema;
  }

  return ema;
}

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

function calculateMacd(values) {
  if (values.length < 35) return null;

  const fast = [];
  const slow = [];

  for (let i = 0; i < values.length; i++) {
    const slice = values.slice(0, i + 1);

    fast.push(calculateEma(slice, 12));
    slow.push(calculateEma(slice, 26));
  }

  const valid = fast.map((value, index) =>
    value === null || slow[index] === null
      ? null
      : value - slow[index]
  ).filter(value => value !== null);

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
  ) / recent.length;
}

function analyzeCandles(candles) {
  if (!Array.isArray(candles) || candles.length < 50) {
    return {
      ready: false,
      trend: "WAITING",
      reason: "At least 50 candles required",
      candleCount: candles?.length || 0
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
      reason: "Indicator calculation incomplete",
      candleCount: candles.length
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

  return {
    ready: true,
    trend: bullish
      ? "BULLISH"
      : bearish
        ? "BEARISH"
        : "SIDEWAYS",
    close: Number(close.toFixed(2)),
    ema9: Number(ema9.toFixed(2)),
    ema21: Number(ema21.toFixed(2)),
    rsi: Number(rsi.toFixed(2)),
    macd: Number(macd.macd.toFixed(4)),
    macdSignal: Number(macd.signal.toFixed(4)),
    histogram: Number(macd.histogram.toFixed(4)),
    atr: Number(atr.toFixed(2)),
    candleCount: candles.length
  };
}

// =====================================
// CHAT AND SIGNAL ALERTS
// =====================================

function broadcastLiveEvent(event, data) {
  const payload =
    `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;

  for (const client of liveClients) {
    try {
      client.write(payload);
    } catch {
      liveClients.delete(client);
    }
  }
}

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

function sendMarketAlert(market, signal, price) {
  const direction =
    String(signal || "WAIT").toUpperCase();

  if (!["BUY", "SELL", "WAIT"].includes(direction)) {
    return null;
  }

  return addChatMessage(
    "MARKET_ALERT",
    `${market}: ${direction} signal at ${Number(price) || 0}`,
    {
      market,
      signal: direction,
      price: Number(price) || 0
    }
  );
}

function processSignalAlerts(signals) {
  for (const [market, result] of Object.entries(signals)) {
    if (!result || !result.ready) continue;

    const currentAction = result.action || "WAIT";
    const previousAction = lastAlertState[market];

    if (previousAction === undefined) {
      lastAlertState[market] = currentAction;
      continue;
    }

    if (previousAction === currentAction) continue;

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

    if (
      currentAction === "BUY" ||
      currentAction === "SELL"
    ) {
      sendMarketAlert(market, currentAction, price);
    } else if (
      previousAction === "BUY" ||
      previousAction === "SELL"
    ) {
      addChatMessage(
        "MARKET_ALERT",
        `${market}: Signal changed to WAIT`,
        {
          market,
          signal: "WAIT",
          price
        }
      );
    }

    signalHistory.unshift(historyItem);

    if (signalHistory.length > 200) {
      signalHistory.length = 200;
    }

    broadcastLiveEvent("signal", historyItem);
  }
}
// =====================================
// MULTI-TIMEFRAME SIGNAL ENGINE
// =====================================

app.get("/api/signals", async (req, res) => {
  try {
    if (!checkSession()) {
      return sendError(res, 401, "Please login first");
    }

    if (signalInflight.has("all")) {
      return res.json(await signalInflight.get("all"));
    }

    const promise = (async () => {
      const signals = {};

      const intervals = {
        "1m": "1min",
        "5m": "5min",
        "15m": "15min"
      };

      for (const market of Object.keys(MARKET_CONFIG)) {
        const timeframes = {};

        for (const [key, interval] of Object.entries(intervals)) {
          try {
            const candles = await getCandles(
              market,
              interval
            );

            timeframes[key] = analyzeCandles(candles);

          } catch (error) {
            timeframes[key] = {
              ready: false,
              trend: "WAITING",
              reason: error.message
            };
          }
        }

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
        let reason = "Timeframe confirmation incomplete";

        if (bullish) {
          action = "BUY";
          reason = "All timeframes confirm bullish trend";
        } else if (bearish) {
          action = "SELL";
          reason = "All timeframes confirm bearish trend";
        } else if (allReady) {
          reason = "Indicators do not fully agree";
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
          riskReward: action === "WAIT" ? null : "1:3",
          timeframes
        };
      }

      processSignalAlerts(signals);

      return {
        success: true,
        strategy: "ADVANCED_COMBINED",
        signals,
        mode: CONFIG.MODE,
        realOrders: false,
        timestamp: new Date().toISOString()
      };
    })();

    signalInflight.set("all", promise);

    try {
      res.json(await promise);
    } finally {
      signalInflight.delete("all");
    }

  } catch (error) {
    console.error("[ADVANCED SIGNALS]", error.message);
    sendError(res, 502, error.message);
  }
});

// =====================================
// LIVE STREAM
// =====================================

app.get("/api/live-stream", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache, no-transform");
  res.setHeader("Connection", "keep-alive");
  res.setHeader("X-Accel-Buffering", "no");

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
      res.write(`: heartbeat ${Date.now()}\n\n`);
    } catch {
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
// CHAT API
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

app.post("/api/chat", (req, res) => {
  const message =
    String(req.body.message || "").trim();

  if (!message) {
    return sendError(res, 400, "Message is required");
  }

  if (message.length > 300) {
    return sendError(res, 400, "Message is too long");
  }

  const item = addChatMessage("USER", message);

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
    return sendError(res, 400, "Invalid signal data");
  }

  const item = {
    id: Date.now(),
    market: String(signal.market || "UNKNOWN"),
    signal: String(signal.signal || "WAIT"),
    timeframe: String(signal.timeframe || "UNKNOWN"),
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

app.get("/api/signal-history", (req, res) => {
  res.json({
    success: true,
    history: signalHistory.slice(0, 100)
  });
});

// =====================================
// PAPER TRADING
// =====================================

function getPaperSummary() {
  let invested = 0;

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

app.get("/api/paper", (req, res) => {
  res.json({
    success: true,
    mode: "PAPER_TRADING_ONLY",
    realOrdersEnabled: false,
    account: getPaperSummary()
  });
});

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
    return sendError(res, 400, "Invalid market");
  }

  if (!["BUY", "SELL"].includes(side)) {
    return sendError(res, 400, "Side must be BUY or SELL");
  }

  if (
    !Number.isSafeInteger(quantity) ||
    quantity <= 0 ||
    quantity > 100000
  ) {
    return sendError(res, 400, "Invalid quantity");
  }

  if (
    !Number.isFinite(price) ||
    price <= 0 ||
    price > 100000000
  ) {
    return sendError(res, 400, "Invalid price");
  }

  const value = quantity * price;

  if (!Number.isFinite(value)) {
    return sendError(res, 400, "Invalid trade value");
  }

  let position = paperAccount.positions[market];

  if (side === "BUY") {
    if (value > paperAccount.balance) {
      return sendError(res, 400, "Insufficient paper balance");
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
      return sendError(res, 400, "Insufficient paper position");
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
  paperAccount.balance = CONFIG.PAPER_BALANCE;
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
  console.error("SERVER ERROR:", err.message);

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
  console.log(
    "Kotak API queue gap:",
    CONFIG.API_MIN_GAP_MS,
    "ms"
  );
  console.log("Server running on port:", PORT);
  console.log("================================");
});
