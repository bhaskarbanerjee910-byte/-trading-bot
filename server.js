
require("dotenv").config();

const express = require("express");

const app = express();

app.disable("x-powered-by");
app.use(express.json({ limit: "20kb" }));

const PORT = process.env.PORT || 3000;

const BASE_LOGIN_URL =
  "https://mis.kotaksecurities.com/login/1.0";

const NEO_FIN_KEY = "neotradeapi";

// =====================================
// CONFIGURATION
// =====================================

const CONFIG = {
  PROJECT: "AARADHYA TRADING BOT V20",
  MODE: "PAPER",
  REAL_ORDERS: false,
  SESSION_TIMEOUT: 12 * 60 * 60 * 1000
};

// =====================================
// SESSION MANAGEMENT
// =====================================

let neoSession = {
  authenticated: false,
  viewToken: null,
  viewSid: null,
  authToken: null,
  sid: null,
  baseUrl: null,
  loginTime: null,
  lastActivity: null
};

function clearSession() {
  neoSession = {
    authenticated: false,
    viewToken: null,
    viewSid: null,
    authToken: null,
    sid: null,
    baseUrl: null,
    loginTime: null,
    lastActivity: null
  };
}

function checkSession() {
  if (!neoSession.authenticated) {
    return false;
  }

  const elapsed =
    Date.now() - new Date(neoSession.lastActivity).getTime();

  if (elapsed > CONFIG.SESSION_TIMEOUT) {
    clearSession();
    return false;
  }

  neoSession.lastActivity = new Date().toISOString();

  return true;
}

// =====================================
// HTTP HELPERS
// =====================================

async function readResponse(response) {
  const text = await response.text();

  try {
    return JSON.parse(text);
  } catch {
    return {
      message: "Invalid response received from Kotak Neo"
    };
  }
}

function safeError(error) {
  return {
    success: false,
    message: error.name === "AbortError"
      ? "Kotak API request timed out"
      : "Server request failed. Check connection and configuration."
  };
}

// =====================================
// MARKET CONFIGURATION
// =====================================

const MARKETS = [
  {
    name: "NIFTY 50",
    symbol: "NIFTY"
  },
  {
    name: "BANK NIFTY",
    symbol: "BANKNIFTY"
  },
  {
    name: "SENSEX",
    symbol: "SENSEX"
  }
];

// =====================================
// PAPER TRADING DATABASE
// =====================================

let paperTrades = [];

let paperBalance = 100000;

let nextTradeId = 1;

// =====================================
// HEALTH CHECK
// =====================================

app.get("/api/health", (req, res) => {
  res.json({
    success: true,
    project: CONFIG.PROJECT,
    broker: "Kotak Neo",
    server: "Running",
    mode: "PAPER_TRADING_ONLY",
    realOrders: false,
    timestamp: new Date().toISOString()
  });
});

// =====================================
// STATUS
// =====================================

app.get("/api/status", (req, res) => {
  const active = checkSession();

  res.json({
    success: true,
    project: CONFIG.PROJECT,
    broker: "Kotak Neo",
    authenticated: active,
    loginTime: active ? neoSession.loginTime : null,
    tradingMode: "PAPER",
    realOrdersEnabled: false,
    paperBalance
  });
});

// =====================================
// STEP 1: TOTP LOGIN
// =====================================

app.post("/api/kotak/login", async (req, res) => {
  try {
    const {
      mobileNumber,
      ucc,
      totp
    } = req.body || {};

    if (!mobileNumber || !ucc || !totp) {
      return res.status(400).json({
        success: false,
        message: "Mobile number, UCC and TOTP are required"
      });
    }

    if (!/^\+?[0-9]{10,15}$/.test(String(mobileNumber))) {
      return res.status(400).json({
        success: false,
        message: "Invalid mobile number format"
      });
    }

    if (!/^[0-9]{6}$/.test(String(totp))) {
      return res.status(400).json({
        success: false,
        message: "Valid 6-digit TOTP required"
      });
    }

    if (!process.env.KOTAK_ACCESS_TOKEN) {
      return res.status(500).json({
        success: false,
        message: "KOTAK_ACCESS_TOKEN missing in .env"
      });
    }

    // Clear previous session
    clearSession();

    const response = await fetch(
      `${BASE_LOGIN_URL}/tradeApiLogin`,
      {
        method: "POST",

        headers: {
          Authorization: process.env.KOTAK_ACCESS_TOKEN,
          "neo-fin-key": NEO_FIN_KEY,
          "Content-Type": "application/json"
        },

        body: JSON.stringify({
          mobileNumber: String(mobileNumber),
          ucc: String(ucc),
          totp: String(totp)
        }),

        signal: AbortSignal.timeout(15000)
      }
    );

    const result = await readResponse(response);

    if (
      !response.ok ||
      !result.data?.token ||
      !result.data?.sid
    ) {
      return res.status(
        response.status >= 400 ? response.status : 401
      ).json({
        success: false,
        message: result.message || "Kotak TOTP login failed"
      });
    }

    neoSession.viewToken = result.data.token;
    neoSession.viewSid = result.data.sid;

    res.json({
      success: true,
      message: "TOTP login successful",
      nextStep: "MPIN validation required"
    });

  } catch (error) {
    console.error("TOTP Login Error:", error.message);
    res.status(500).json(safeError(error));
  }
});

// =====================================
// STEP 2: MPIN VALIDATION
// =====================================

app.post("/api/kotak/validate", async (req, res) => {
  try {
    const { mpin } = req.body || {};

    if (!/^[0-9]{6}$/.test(String(mpin || ""))) {
      return res.status(400).json({
        success: false,
        message: "Valid 6-digit MPIN required"
      });
    }

    if (
      !neoSession.viewToken ||
      !neoSession.viewSid
    ) {
      return res.status(401).json({
        success: false,
        message: "Complete TOTP login first"
      });
    }

    if (!process.env.KOTAK_ACCESS_TOKEN) {
      return res.status(500).json({
        success: false,
        message: "Kotak API access token missing"
      });
    }

    const response = await fetch(
      `${BASE_LOGIN_URL}/tradeApiValidate`,
      {
        method: "POST",

        headers: {
          Authorization: process.env.KOTAK_ACCESS_TOKEN,
          "neo-fin-key": NEO_FIN_KEY,
          sid: neoSession.viewSid,
          Auth: neoSession.viewToken,
          "Content-Type": "application/json"
        },

        body: JSON.stringify({
          mpin: String(mpin)
        }),

        signal: AbortSignal.timeout(15000)
      }
    );

    const result = await readResponse(response);

    if (
      !response.ok ||
      !result.data?.token ||
      !result.data?.sid ||
      !result.data?.baseUrl
    ) {
      clearSession();

      return res.status(
        response.status >= 400 ? response.status : 401
      ).json({
        success: false,
        message: result.message || "MPIN validation failed"
      });
    }

    neoSession.authToken = result.data.token;
    neoSession.sid = result.data.sid;
    neoSession.baseUrl = result.data.baseUrl;

    neoSession.authenticated = true;
    neoSession.loginTime = new Date().toISOString();
    neoSession.lastActivity = new Date().toISOString();

    neoSession.viewToken = null;
    neoSession.viewSid = null;

    res.json({
      success: true,
      message: "Kotak Neo authentication successful",
      authenticated: true,
      tradingMode: "PAPER",
      realOrdersEnabled: false
    });

  } catch (error) {
    console.error("MPIN Validation Error:", error.message);
    res.status(500).json(safeError(error));
  }
});

// =====================================
// LOGOUT
// =====================================

app.post("/api/kotak/logout", (req, res) => {
  clearSession();

  res.json({
    success: true,
    message: "Kotak Neo session cleared"
  });
});

// =====================================
// MARKETS
// =====================================

app.get("/api/markets", (req, res) => {
  res.json({
    success: true,
    markets: MARKETS
  });
});

// =====================================
// CANDLES
// =====================================

app.get("/api/candles", (req, res) => {
  res.status(501).json({
    success: false,
    message: "Live candle adapter is not configured yet",
    mode: "PAPER"
  });
});

// =====================================
// TRADING SIGNALS
// =====================================

app.get("/api/signals", (req, res) => {
  res.json({
    success: true,
    mode: "PAPER",

    indicators: [
      "EMA",
      "RSI",
      "MACD",
      "VWAP",
      "ATR"
    ],

    markets: MARKETS,

    signalStatus: "WAITING_FOR_LIVE_DATA",

    message:
      "Real signals require verified live market data"
  });
});

// =====================================
// LIVE STREAM (SSE)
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

  res.flushHeaders?.();

  res.write(
    `data: ${JSON.stringify({
      status: "connected",
      mode: "PAPER",
      realOrders: false
    })}\n\n`
  );

  const interval = setInterval(() => {
    if (res.destroyed) {
      clearInterval(interval);
      return;
    }

    res.write(
      `data: ${JSON.stringify({
        time: new Date().toISOString(),
        status: "waiting_for_market_data",
        authenticated: checkSession()
      })}\n\n`
    );

  }, 15000);

  req.on("close", () => {
    clearInterval(interval);
  });
});

// =====================================
// RECONNECT
// =====================================

app.post("/api/reconnect", (req, res) => {
  const active = checkSession();

  res.json({
    success: true,
    authenticated: active,

    message: active
      ? "Session is active"
      : "Fresh authentication required"
  });
});

// =====================================
// PAPER TRADING
// =====================================

app.post("/api/paper", (req, res) => {
  try {
    const {
      symbol,
      side,
      quantity,
      price
    } = req.body || {};

    const validMarket = MARKETS.some(
      market => market.symbol === symbol
    );

    if (!validMarket) {
      return res.status(400).json({
        success: false,
        message: "Unsupported market symbol"
      });
    }

    if (!["BUY", "SELL"].includes(side)) {
      return res.status(400).json({
        success: false,
        message: "Side must be BUY or SELL"
      });
    }

    const qty = Number(quantity);
    const tradePrice = Number(price);

    if (
      !Number.isSafeInteger(qty) ||
      qty <= 0 ||
      qty > 100000
    ) {
      return res.status(400).json({
        success: false,
        message: "Invalid quantity"
      });
    }

    if (
      !Number.isFinite(tradePrice) ||
      tradePrice <= 0 ||
      tradePrice > 100000000
    ) {
      return res.status(400).json({
        success: false,
        message: "Invalid price"
      });
    }

    const total = qty * tradePrice;

    if (!Number.isFinite(total)) {
      return res.status(400).json({
        success: false,
        message: "Invalid trade value"
      });
    }

    if (side === "BUY" && total > paperBalance) {
      return res.status(400).json({
        success: false,
        message: "Insufficient paper balance"
      });
    }

    if (side === "BUY") {
      paperBalance -= total;
    } else {
      paperBalance += total;
    }

    const trade = {
      id: nextTradeId++,
      symbol,
      side,
      quantity: qty,
      price: tradePrice,
      total,
      status: "EXECUTED",
      mode: "PAPER",
      time: new Date().toISOString()
    };

    paperTrades.push(trade);

    res.json({
      success: true,
      message: "Paper trade executed",
      trade,
      paperBalance
    });

  } catch (error) {
    res.status(500).json(safeError(error));
  }
});

// =====================================
// PAPER TRADE HISTORY
// =====================================

app.get("/api/paper/history", (req, res) => {
  res.json({
    success: true,
    mode: "PAPER",
    totalTrades: paperTrades.length,
    paperBalance,
    trades: paperTrades
  });
});

// =====================================
// PAPER BALANCE RESET
// =====================================

app.post("/api/paper/reset", (req, res) => {
  paperTrades = [];
  paperBalance = 100000;
  nextTradeId = 1;

  res.json({
    success: true,
    message: "Paper account reset",
    paperBalance
  });
});

// =====================================
// REAL ORDERS DISABLED
// =====================================

app.post("/api/order", (req, res) => {
  return res.status(403).json({
    success: false,
    message: "REAL ORDER EXECUTION IS DISABLED",
    tradingMode: "PAPER_ONLY"
  });
});

// =====================================
// UNKNOWN ROUTE
// =====================================

app.use((req, res) => {
  res.status(404).json({
    success: false,
    message: "API endpoint not found",
    path: req.path
  });
});

// =====================================
// GLOBAL ERROR HANDLER
// =====================================

app.use((error, req, res, next) => {
  console.error("Server Error:", error.message);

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
  console.log("--------------------------------");
  console.log(" AARADHYA TRADING BOT V20");
  console.log(" Broker: KOTAK NEO");
  console.log(" Mode: PAPER TRADING ONLY");
  console.log(" Real Orders: DISABLED");
  console.log(` Server: http://localhost:${PORT}`);
  console.log("--------------------------------");
});
