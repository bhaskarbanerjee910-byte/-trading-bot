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
