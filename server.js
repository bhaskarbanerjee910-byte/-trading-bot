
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
  SESSION_TIMEOUT: 12 * 60 * 60 * 1000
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
  balance: 50000,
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

    const result = await response.json().catch(() => ({}));

    if (!response.ok) {
      throw new Error(
        result.message ||
        result.error ||
        `Kotak API HTTP ${response.status}`
      );
    }

    if (
      result.status === "error" ||
      result.data?.status === "error"
    ) {
      throw new Error(
        result.message ||
        result.data?.message ||
        "Kotak authentication failed"
      );
    }

    return result.data || result;

  } finally {
    clearTimeout(timeout);
  }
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
  if (!neoSession.authenticated || !neoSession.createdAt) {
    return false;
  }

  return (
    Date.now() - neoSession.createdAt >
    CONFIG.SESSION_TIMEOUT
  );
}

// =====================================
// STATIC DASHBOARD
// Save HTML inside public/index.html
// =====================================

app.use(express.static(path.join(__dirname, "public")));

app.get("/", (req, res) => {
  res.sendFile(
    path.join(__dirname, "public", "index.html"),
    err => {
      if (err && !res.headersSent) {
        res.json({
          success: true,
          project: CONFIG.PROJECT,
          message: "Dashboard HTML not found in public folder"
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
        "KOTAK_ACCESS_TOKEN is missing in Render Environment"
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

    if (!mobileNumber || !ucc || !/^\d{6}$/.test(totp)) {
      return sendError(
        res,
        400,
        "Mobile Number, UCC and valid 6-digit TOTP are required"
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
        "Kotak did not return the required View Session"
      );
    }

    neoSession.viewToken = result.token;
    neoSession.viewSid = result.sid;

    res.json({
      success: true,
      message: "TOTP verified. Enter your MPIN to continue.",
      nextStep: "MPIN_VALIDATION"
    });

  } catch (error) {
    console.error("[KOTAK TOTP]", error.message);

    clearNeoSession();

    sendError(
      res,
      401,
      error.name === "AbortError"
        ? "Kotak login timed out. Please try again."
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
        "KOTAK_ACCESS_TOKEN is missing"
      );
    }

    const mpin = String(
      req.body.mpin || ""
    ).trim();

    if (!/^\d{6}$/.test(mpin)) {
      return sendError(
        res,
        400,
        "Enter your 6-digit MPIN"
      );
    }

    if (!neoSession.viewToken || !neoSession.viewSid) {
      return sendError(
        res,
        401,
        "Please complete TOTP login first"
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

    if (!result.token || !result.sid || !result.baseUrl) {
      return sendError(
        res,
        502,
        "Kotak did not return a complete Trade Session"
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
    console.error("[KOTAK MPIN]", error.message);

    clearNeoSession();

    sendError(
      res,
      401,
      error.name === "AbortError"
        ? "Kotak validation timed out"
        : error.message
    );
  }
});

// =====================================
// KOTAK LOGOUT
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
  if (sessionExpired()) {
    clearNeoSession();
  }

  res.json({
    success: true,
    authenticated: neoSession.authenticated,
    broker: CONFIG.BROKER,
    mode: CONFIG.MODE,
    realOrders: false
  });
});

// =====================================
// MARKET DATA PLACEHOLDER
// Live market adapter not configured yet
// =====================================

app.get("/api/markets", (req, res) => {
  res.json({
    success: true,
    markets: [
      {
        symbol: "NIFTY",
        ltp: null,
        change: null,
        changePercent: null,
        dataStatus: "NOT_CONFIGURED"
      },
      {
        symbol: "BANKNIFTY",
        ltp: null,
        change: null,
        changePercent: null,
        dataStatus: "NOT_CONFIGURED"
      },
      {
        symbol: "SENSEX",
        ltp: null,
        change: null,
        changePercent: null,
        dataStatus: "NOT_CONFIGURED"
      }
    ]
  });
});

// =====================================
// CANDLES
// =====================================

app.get("/api/candles", (req, res) => {
  res.json({
    success: true,
    market: req.query.market || "NIFTY",
    interval: req.query.interval || "1",
    candles: [],
    message: "Market data adapter not configured"
  });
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
      NIFTY: waiting,
      BANKNIFTY: waiting,
      SENSEX: waiting
    }
  });
});

// =====================================
// LIVE STREAM - SSE
// =====================================

app.get("/api/live-stream", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");
  res.flushHeaders?.();

  res.write("event: connected\ndata: {}\n\n");

  const heartbeat = setInterval(() => {
    res.write(": heartbeat\n\n");
  }, 20000);

  req.on("close", () => {
    clearInterval(heartbeat);
  });
});

// =====================================
// RECONNECT
// =====================================

app.post("/api/reconnect", (req, res) => {
  res.json({
    success: true,
    message: "Connection check completed",
    authenticated: neoSession.authenticated,
    realOrders: false
  });
});

// =====================================
// PAPER TRADING
// =====================================

app.post("/api/paper", (req, res) => {
  try {
    const symbol = String(req.body.symbol || "").toUpperCase();
    const side = String(req.body.side || "").toUpperCase();

    const quantity = Number(req.body.quantity);
    const price = Number(req.body.price);

    if (!["NIFTY", "BANKNIFTY", "SENSEX"].includes(symbol)) {
      return sendError(res, 400, "Invalid symbol");
    }

    if (!["BUY", "SELL"].includes(side)) {
      return sendError(res, 400, "Invalid side");
    }

    if (
      !Number.isSafeInteger(quantity) ||
      quantity < 1 ||
      !Number.isFinite(price) ||
      price <= 0
    ) {
      return sendError(res, 400, "Invalid quantity or price");
    }

    const total = quantity * price;

    if (!Number.isFinite(total)) {
      return sendError(res, 400, "Invalid trade value");
    }

    const held = paper.positions[symbol] || 0;

    if (side === "BUY") {
      if (total > paper.balance) {
        return sendError(res, 400, "Insufficient paper balance");
      }

      paper.balance -= total;
      paper.positions[symbol] = held + quantity;

    } else {
      if (quantity > held) {
        return sendError(res, 400, "Not enough paper quantity to sell");
      }

      paper.positions[symbol] = held - quantity;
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
    console.error("[PAPER]", error.message);
    sendError(res, 500, "Paper trade failed");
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
    balance: 50000,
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
// REAL ORDER EXECUTION - DISABLED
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
  console.error("[SERVER ERROR]", error.message);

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
