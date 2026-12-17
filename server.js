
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

// =====================================
// MARKET CONFIGURATION
// =====================================

const MARKET_CONFIG = {
  NIFTY: {
    name: "NIFTY 50",
    neoSymbol: "nse_cm|Nifty 50",
    historyEnv: "NIFTY_HIST_NEOSYMBOL"
  },

  BANKNIFTY: {
    name: "BANK NIFTY",
    neoSymbol: "nse_cm|Nifty Bank",
    historyEnv: "BANKNIFTY_HIST_NEOSYMBOL"
  },

  SENSEX: {
    name: "SENSEX",
    neoSymbol: "bse_cm|SENSEX",
    historyEnv: "SENSEX_HIST_NEOSYMBOL"
  }
};

const INTERVAL_MAP = {
  "1": "1min",
  "5": "5min",
  "15": "15min"
};

// =====================================
// IN-MEMORY SESSION
// =====================================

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
// HELPERS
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
  if (
    !neoSession.authenticated ||
    !neoSession.createdAt
  ) {
    return false;
  }

  return (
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

  if (parsed.protocol !== "https:") {
    throw new Error("Invalid Kotak base URL");
  }

  if (
    !parsed.hostname.endsWith("kotaksecurities.com")
  ) {
    throw new Error("Untrusted Kotak API host");
  }

  return neoSession.baseUrl.replace(/\/+$/, "");
}

function formatDate(date) {
  const parts = new Intl.DateTimeFormat(
    "en-CA",
    {
      timeZone: "Asia/Kolkata",
      year: "numeric",
      month: "2-digit",
      day: "2-digit"
    }
  ).formatToParts(date);

  const values = {};

  for (const part of parts) {
    values[part.type] = part.value;
  }

  return `${values.year}-${values.month}-${values.day}`;
}

// =====================================
// KOTAK POST REQUEST
// =====================================

async function kotakRequest(url, headers, body) {
  const controller = new AbortController();

  const timeout = setTimeout(
    () => controller.abort(),
    20000
  );

  try {
    const response = await fetch(url, {
      method: "POST",

      headers: {
        "Content-Type": "application/json",
        ...headers
      },

      body: JSON.stringify(body),
      signal: controller.signal
    });

    const result = await response.json().catch(
      () => ({})
    );

    if (!response.ok) {
      throw new Error(
        result.message ||
        result.emsg ||
        result.error ||
        `Kotak HTTP ${response.status}`
      );
    }

    if (
      result.status === "error" ||
      result.status === "ERROR" ||
      result.stat === "Not_Ok" ||
      result.data?.status === "error"
    ) {
      throw new Error(
        result.message ||
        result.emsg ||
        result.data?.message ||
        "Kotak API error"
      );
    }

    return result.data || result;

  } finally {
    clearTimeout(timeout);
  }
}

// =====================================
// KOTAK GET REQUEST
// =====================================

async function kotakGet(url) {
  const controller = new AbortController();

  const timeout = setTimeout(
    () => controller.abort(),
    20000
  );

  try {
    const response = await fetch(url, {
      method: "GET",

      headers: {
        "Authorization": getAccessToken(),
        "Content-Type": "application/json"
      },

      signal: controller.signal
    });

    const result = await response.json().catch(
      () => ({})
    );

    if (!response.ok) {
      throw new Error(
        result.message ||
        result.emsg ||
        result.fault?.message ||
        `Kotak HTTP ${response.status}`
      );
    }

    if (
      result.status === "error" ||
      result.status === "ERROR" ||
      result.stat === "Not_Ok"
    ) {
      throw new Error(
        result.message ||
        result.emsg ||
        result.fault?.message ||
        "Kotak market API error"
      );
    }

    return result;

  } finally {
    clearTimeout(timeout);
  }
}

// =====================================
// STATIC DASHBOARD
// =====================================

app.use(
  express.static(
    path.join(__dirname, "public")
  )
);

app.get("/", (req, res) => {
  res.sendFile(
    path.join(
      __dirname,
      "public",
      "index.html"
    ),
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

    const mobileNumber = String(
      req.body.mobileNumber || ""
    ).trim();

    const ucc = String(
      req.body.ucc || ""
    ).trim();

    const totp = String(
      req.body.totp || ""
    ).trim();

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
    console.error(
      "[KOTAK LOGIN]",
      error.message
    );

    clearNeoSession();

    sendError(
      res,
      401,
      error.name === "AbortError"
        ? "Kotak login timeout"
        : error.message
    );
  }
});

// =====================================
// KOTAK MPIN VALIDATION
// =====================================

app.post("/api/kotak/validate", async (req, res) => {
  try {
    const accessToken = getAccessToken();

    if (!accessToken) {
      return sendError(
        res,
        500,
        "KOTAK_ACCESS_TOKEN missing"
      );
    }

    const mpin = String(
      req.body.mpin || ""
    ).trim();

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

      {
        mpin
      }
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
      message: "Kotak Neo authentication successful",
      mode: CONFIG.MODE,
      realOrders: false
    });

  } catch (error) {
    console.error(
      "[KOTAK MPIN]",
      error.message
    );

    clearNeoSession();

    sendError(
      res,
      401,
      error.name === "AbortError"
        ? "Kotak validation timeout"
        : error.message
    );
  }
});

// =====================================
// LOGOUT
// =====================================

app.post("/api/kotak/logout", (req, res) => {
  clearNeoSession();

  res.json({
    success: true,
    message: "Local Kotak session cleared"
  });
});

// =====================================
// STATUS
// =====================================

app.get("/api/status", (req, res) => {
  const authenticated = checkSession();

  res.json({
    success: true,
    authenticated,
    broker: CONFIG.BROKER,
    mode: CONFIG.MODE,
    realOrders: false
  });
});

// =====================================
// MARKET QUOTES
// =====================================

function getMarketRows(result) {
  if (Array.isArray(result)) {
    return result;
  }

  if (Array.isArray(result.data)) {
    return result.data;
  }

  if (Array.isArray(result.data?.quotes)) {
    return result.data.quotes;
  }

  return [];
}

app.get("/api/markets", async (req, res) => {
  try {
    if (!checkSession()) {
      return res.json({
        success: true,
        markets: Object.entries(
          MARKET_CONFIG
        ).map(([symbol, config]) => ({
          symbol,
          name: config.name,
          ltp: null,
          change: null,
          changePercent: null,
          dataStatus: "NOT_AUTHENTICATED"
        }))
      });
    }

    const symbols = Object.values(
      MARKET_CONFIG
    )
      .map(item => item.neoSymbol)
      .join(",");

    const url =
      `${safeBaseUrl()}` +
      `/script-details/1.0/quotes/neosymbol/` +
      `${symbols}/all`;

    const result = await kotakGet(url);

    const rows = getMarketRows(result);

    const markets = Object.entries(
      MARKET_CONFIG
    ).map(([symbol, config]) => {

      const expected = config.neoSymbol
        .split("|")[1]
        .toUpperCase();

      const row = rows.find(item =>
        String(item.exchange_token || "")
          .toUpperCase() === expected
      );

      if (
        !row ||
        !Number.isFinite(Number(row.ltp))
      ) {
        return {
          symbol,
          name: config.name,
          ltp: null,
          change: null,
          changePercent: null,
          dataStatus: "NO_DATA"
        };
      }

      return {
        symbol,
        name: config.name,
        ltp: Number(row.ltp),
        change: Number(row.change || 0),
        changePercent: Number(row.per_change || 0),
        previousClose: Number(
          row.ohlc?.close || 0
        ),
        lastTickAt: row.lstup_time || null,
        dataStatus: "LIVE"
      };
    });

    res.json({
      success: true,
      markets,
      timestamp: new Date().toISOString()
    });

  } catch (error) {
    console.error(
      "[MARKET DATA]",
      error.message
    );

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

app.get("/api/candles", async (req, res) => {
  try {
    if (!checkSession()) {
      return res.status(401).json({
        success: false,
        candles: [],
        message: "Kotak session not authenticated"
      });
    }

    const market = String(
      req.query.market || "NIFTY"
    ).toUpperCase();

    const interval = String(
      req.query.interval || "1"
    );

    const config = MARKET_CONFIG[market];

    if (!config) {
      return sendError(
        res,
        400,
        "Invalid market"
      );
    }

    if (!INTERVAL_MAP[interval]) {
      return sendError(
        res,
        400,
        "Invalid interval"
      );
    }

    const historySymbol = process.env[
      config.historyEnv
    ];

    if (
      !historySymbol ||
      !/^(nse_cm|nse_fo|bse_cm|bse_fo)\|[A-Za-z0-9_-]+$/.test(
        historySymbol
      )
    ) {
      return res.status(503).json({
        success: false,
        candles: [],
        message:
          `${config.name} historical instrument token is not configured. ` +
          `Set ${config.historyEnv} in Render Environment.`
      });
    }

    const toDate = new Date();

    const fromDate = new Date(
      toDate.getTime() -
      7 * 24 * 60 * 60 * 1000
    );

    const params = new URLSearchParams({
      neosymbol: historySymbol,
      fromdate: formatDate(fromDate),
      todate: formatDate(toDate),
      interval: INTERVAL_MAP[interval]
    });

    const url =
      `${safeBaseUrl()}` +
      `/market-data/1.0/historical/details?` +
      params.toString();

    const result = await kotakGet(url);

    const rawCandles =
      result.data?.candles || [];

    const candles = rawCandles
      .filter(row =>
        Array.isArray(row) &&
        row.length >= 6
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

    res.json({
      success: true,
      market,
      interval,
      candles
    });

  } catch (error) {
    console.error(
      "[CANDLES]",
      error.message
    );

    res.status(502).json({
      success: false,
      candles: [],
      message: error.message
    });
  }
});

// =====================================
// SIGNALS
// =====================================

app.get("/api/signals", (req, res) => {
  const waiting = {
    ready: false,
    trend: "WAITING",
    alignment: 0,

    timeframes: {
      "1m": { trend: "WAITING" },
      "5m": { trend: "WAITING" },
      "15m": { trend: "WAITING" }
    }
  };

  res.json({
    success: true,

    signals: {
      NIFTY: { ...waiting },
      BANKNIFTY: { ...waiting },
      SENSEX: { ...waiting }
    }
  });
});

// =====================================
// LIVE STREAM SSE
// =====================================

app.get("/api/live-stream", (req, res) => {
  res.setHeader(
    "Content-Type",
    "text/event-stream"
  );

  res.setHeader(
    "Cache-Control",
    "no-cache"
  );

  res.setHeader(
    "Connection",
    "keep-alive"
  );

  res.flushHeaders?.();

  res.write(
    "event: connected\ndata: {}\n\n"
  );

  const heartbeat = setInterval(() => {
    if (!res.writableEnded) {
      res.write(": heartbeat\n\n");
    }
  }, 20000);

  req.on("close", () => {
    clearInterval(heartbeat);
  });
});

// =====================================
// RECONNECT
// =====================================

app.post("/api/reconnect", (req, res) => {
  const authenticated = checkSession();

  res.json({
    success: true,
    message: authenticated
      ? "Kotak session available"
      : "Please login again",
    authenticated,
    realOrders: false
  });
});

// =====================================
// PAPER TRADING
// =====================================

app.post("/api/paper", (req, res) => {
  try {
    const symbol = String(
      req.body.symbol || ""
    ).toUpperCase();

    const side = String(
      req.body.side || ""
    ).toUpperCase();

    const quantity = Number(
      req.body.quantity
    );

    const price = Number(
      req.body.price
    );

    if (
      !Object.prototype.hasOwnProperty.call(
        MARKET_CONFIG,
        symbol
      )
    ) {
      return sendError(
        res,
        400,
        "Invalid symbol"
      );
    }

    if (!["BUY", "SELL"].includes(side)) {
      return sendError(
        res,
        400,
        "Invalid side"
      );
    }

    if (
      !Number.isSafeInteger(quantity) ||
      quantity < 1 ||
      !Number.isFinite(price) ||
      price <= 0
    ) {
      return sendError(
        res,
        400,
        "Invalid quantity or price"
      );
    }

    const total = quantity * price;

    if (!Number.isFinite(total)) {
      return sendError(
        res,
        400,
        "Invalid trade value"
      );
    }

    const held =
      paper.positions[symbol] || 0;

    if (side === "BUY") {
      if (total > paper.balance) {
        return sendError(
          res,
          400,
          "Insufficient paper balance"
        );
      }

      paper.balance -= total;

      paper.positions[symbol] =
        held + quantity;

    } else {
      if (quantity > held) {
        return sendError(
          res,
          400,
          "Not enough paper quantity to sell"
        );
      }

      paper.positions[symbol] =
        held - quantity;

      paper.balance += total;
    }

    const trade = {
      id: Date.now(),
      time: new Date().toISOString(),
      symbol,
      side,
      quantity,
      price,
      total
    };

    paper.trades.push(trade);

    res.json({
      success: true,
      message: "Paper trade completed",
      trade,
      paperBalance: paper.balance,
      positions: paper.positions,
      realOrders: false
    });

  } catch (error) {
    console.error(
      "[PAPER]",
      error.message
    );

    sendError(
      res,
      500,
      "Paper trade failed"
    );
  }
});

// =====================================
// PAPER HISTORY
// =====================================

app.get("/api/paper/history", (req, res) => {
  res.json({
    success: true,
    paperBalance: paper.balance,
    totalTrades: paper.trades.length,
    trades: paper.trades,
    positions: paper.positions
  });
});

// =====================================
// PAPER RESET
// =====================================

app.post("/api/paper/reset", (req, res) => {
  paper = {
    balance: CONFIG.PAPER_BALANCE,
    trades: [],
    positions: {}
  };

  res.json({
    success: true,
    message: "Paper account reset",
    paperBalance: paper.balance
  });
});

// =====================================
// REAL ORDERS DISABLED
// =====================================

app.post("/api/order", (req, res) => {
  return res.status(403).json({
    success: false,
    message: "REAL ORDER EXECUTION IS DISABLED",
    realOrders: false
  });
});

// =====================================
// 404
// =====================================

app.use((req, res) => {
  res.status(404).json({
    success: false,
    message: "API endpoint not found",
    path: req.path
  });
});

// =====================================
// ERROR HANDLER
// =====================================

app.use((error, req, res, next) => {
  console.error(
    "[SERVER ERROR]",
    error.message
  );

  if (res.headersSent) {
    return next(error);
  }

  res.status(500).json({
    success: false,
    message: "Internal server error"
  });
});

// =====================================
// START SERVER
// =====================================

app.listen(PORT, () => {
  console.log("----------------------------------");
  console.log(CONFIG.PROJECT);
  console.log("Broker:", CONFIG.BROKER);
  console.log("Mode:", CONFIG.MODE);
  console.log("Real Orders:", CONFIG.REAL_ORDERS);
  console.log("Server running on port:", PORT);
  console.log("----------------------------------");
});
