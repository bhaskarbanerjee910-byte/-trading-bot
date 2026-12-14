
const express = require("express");
const path = require("path");

const app = express();

app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

app.get("/", (req, res) => {
  res.sendFile(path.join(__dirname, "public", "index.html"));
});

// Honest backend status
app.get("/api/status", (req, res) => {
  res.json({
    status: "online",
    mode: "PAPER_ANALYSIS",
    markets: [
      "NIFTY 50",
      "BANKNIFTY",
      "SENSEX"
    ],
    dataMode: "HISTORICAL_OR_USER_SUPPLIED",
    liveDataConnected: false,
    realOrdersEnabled: false,
    randomPricesEnabled: false
  });
});

// Historical candle analysis input
app.post("/api/analyze", (req, res) => {
  const { market, candles } = req.body || {};

  const allowed = [
    "NIFTY 50",
    "BANKNIFTY",
    "SENSEX"
  ];

  if (!allowed.includes(market)) {
    return res.status(400).json({
      error: "Invalid market"
    });
  }

  if (!Array.isArray(candles) || candles.length < 26) {
    return res.status(400).json({
      error: "At least 26 historical closing prices required"
    });
  }

  const valid = candles.every(
    n => Number.isFinite(n) && n > 0
  );

  if (!valid) {
    return res.status(400).json({
      error: "Invalid candle data"
    });
  }

  res.json({
    status: "accepted",
    market,
    candlesReceived: candles.length,
    analysis: "READY_FOR_PAPER_ANALYSIS",
    liveDataConnected: false,
    realOrdersEnabled: false
  });
});

const PORT = process.env.PORT || 3000;

app.listen(PORT, () => {
  console.log(
    "AI TRADING PRO running on port " + PORT
  );
});
