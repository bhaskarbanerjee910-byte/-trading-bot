
const express = require("express");
const path = require("path");

const app = express();

app.use(express.json());

app.use(
  express.static(path.join(__dirname, "public"))
);

app.get("/", (req, res) => {
  res.sendFile(
    path.join(__dirname, "public", "index.html")
  );
});

app.get("/api/status", (req, res) => {
  res.json({
    status: "online",
    app: "AI Trading Bot Pro V4",
    mode: "PAPER_TRADING",

    markets: [
      "NIFTY 50",
      "BANKNIFTY",
      "SENSEX"
    ],

    forex: [
      "EUR/USD",
      "GBP/USD",
      "USD/JPY",
      "AUD/USD",
      "USD/CAD",
      "USD/CHF",
      "NZD/USD"
    ],

    features: [
      "RSI",
      "EMA",
      "MACD",
      "BUY_SELL_SIGNALS",
      "PAPER_TRADING",
      "FOREX_WATCHLIST"
    ],

    realOrdersEnabled: false
  });
});

const PORT = process.env.PORT || 3000;

app.listen(PORT, () => {
  console.log(
    "AI Trading Bot Pro V4 running on port " + PORT
  );
});
