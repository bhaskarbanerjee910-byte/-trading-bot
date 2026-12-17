
require("dotenv").config();

const express = require("express");

const app = express();

app.use(express.json());

const PORT = process.env.PORT || 3000;

const BASE_LOGIN_URL =
  "https://mis.kotaksecurities.com/login/1.0";

const NEO_FIN_KEY = "neotradeapi";

// In-memory session
let neoSession = {
  authenticated: false,
  viewToken: null,
  viewSid: null,
  authToken: null,
  sid: null,
  baseUrl: null,
  loginTime: null
};

// Health check
app.get("/api/health", (req, res) => {
  res.json({
    success: true,
    project: "AARADHYA Trading Bot",
    broker: "Kotak Neo",
    server: "Running",
    mode: "PAPER_TRADING_ONLY",
    realOrders: false
  });
});

// Status
app.get("/api/status", (req, res) => {
  res.json({
    broker: "Kotak Neo",
    authenticated: neoSession.authenticated,
    loginTime: neoSession.loginTime,
    tradingMode: "PAPER",
    realOrdersEnabled: false
  });
});

// Step 1: TOTP Login
app.post("/api/kotak/login", async (req, res) => {
  try {
    const {
      mobileNumber,
      ucc,
      totp
    } = req.body;

    if (!mobileNumber || !ucc || !totp) {
      return res.status(400).json({
        success: false,
        message:
          "Mobile number, UCC and TOTP are required"
      });
    }

    if (!process.env.KOTAK_ACCESS_TOKEN) {
      return res.status(500).json({
        success: false,
        message: "Kotak API access token missing"
      });
    }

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
          mobileNumber,
          ucc,
          totp
        })
      }
    );

    const result = await response.json();

    if (!response.ok || !result.data?.token) {
      return res.status(response.status || 401).json({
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
    res.status(500).json({
      success: false,
      message: error.message
    });
  }
});

// Step 2: MPIN Validation
app.post("/api/kotak/validate", async (req, res) => {
  try {
    const { mpin } = req.body;

    if (!mpin || !/^\d{6}$/.test(String(mpin))) {
      return res.status(400).json({
        success: false,
        message: "Valid 6-digit MPIN required"
      });
    }

    if (!neoSession.viewToken || !neoSession.viewSid) {
      return res.status(401).json({
        success: false,
        message: "Please complete TOTP login first"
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
        body: JSON.stringify({ mpin })
      }
    );

    const result = await response.json();

    if (!response.ok || !result.data?.token) {
      return res.status(response.status || 401).json({
        success: false,
        message: result.message || "MPIN validation failed"
      });
    }

    neoSession.authToken = result.data.token;
    neoSession.sid = result.data.sid;
    neoSession.baseUrl = result.data.baseUrl;
    neoSession.authenticated = true;
    neoSession.loginTime = new Date().toISOString();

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
    res.status(500).json({
      success: false,
      message: error.message
    });
  }
});

// Logout
app.post("/api/kotak/logout", (req, res) => {
  neoSession = {
    authenticated: false,
    viewToken: null,
    viewSid: null,
    authToken: null,
    sid: null,
    baseUrl: null,
    loginTime: null
  };

  res.json({
    success: true,
    message: "Kotak Neo session cleared"
  });
});

// Market configuration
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

app.get("/api/markets", (req, res) => {
  res.json({
    success: true,
    markets: MARKETS
  });
});

// Market data placeholder
app.get("/api/candles", (req, res) => {
  res.status(501).json({
    success: false,
    message:
      "Market data adapter is not configured yet"
  });
});

// Signal endpoint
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
    message:
      "Signals will be generated after live market data integration"
  });
});

// Live stream
app.get("/api/live-stream", (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");

  res.write(
    `data: ${JSON.stringify({
      status: "connected",
      mode: "PAPER"
    })}\n\n`
  );

  const interval = setInterval(() => {
    res.write(
      `data: ${JSON.stringify({
        time: new Date().toISOString(),
        status: "waiting_for_market_data"
      })}\n\n`
    );
  }, 15000);

  req.on("close", () => {
    clearInterval(interval);
  });
});

// Reconnect
app.post("/api/reconnect", (req, res) => {
  res.json({
    success: true,
    authenticated: neoSession.authenticated,
    message: neoSession.authenticated
      ? "Session is active"
      : "Fresh authentication required"
  });
});

// Real orders permanently disabled
app.post("/api/order", (req, res) => {
  return res.status(403).json({
    success: false,
    message: "REAL ORDER EXECUTION IS DISABLED",
    tradingMode: "PAPER_ONLY"
  });
});

// Paper trading endpoint placeholder
app.post("/api/paper", (req, res) => {
  res.status(501).json({
    success: false,
    message: "Paper trading engine not configured yet"
  });
});

// Start server
app.listen(PORT, () => {
  console.log("--------------------------------");
  console.log(" AARADHYA TRADING BOT");
  console.log(" Broker: KOTAK NEO");
  console.log(" Mode: PAPER TRADING ONLY");
  console.log(" Real Orders: DISABLED");
  console.log(` Server: http://localhost:${PORT}`);
  console.log("--------------------------------");
});
