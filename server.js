
require("dotenv").config();

const express = require("express");
const path = require("path");
const { SmartAPI, WebSocketV2 } =
  require("smartapi-javascript");

const app = express();

app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

let angelStatus = "NOT_CONNECTED";
let lastError = null;
let lastTick = null;
let smartApi = null;
let webSocket = null;

app.get("/", (req, res) => {
  res.sendFile(
    path.join(__dirname, "public", "index.html")
  );
});

app.get("/api/status", (req, res) => {
  res.json({
    status: "online",
    app: "AI Trading Bot Pro V5",
    mode: "PAPER_TRADING",
    angelOne: angelStatus,
    lastError,
    lastTick,
    markets: ["NIFTY 50", "BANKNIFTY", "SENSEX"],
    forex: [
      "EUR/USD",
      "GBP/USD",
      "USD/JPY",
      "AUD/USD",
      "USD/CAD",
      "USD/CHF",
      "NZD/USD"
    ],
    dataProviders: {
      angelOneConfigured: !!process.env.ANGEL_API_KEY,
      forexConfigured: !!process.env.TWELVE_DATA_API_KEY
    },
    realOrdersEnabled: false
  });
});

async function connectAngelOne() {
  const {
    ANGEL_API_KEY,
    ANGEL_CLIENT_CODE,
    ANGEL_PIN,
    ANGEL_TOTP_SECRET
  } = process.env;

  if (
    !ANGEL_API_KEY ||
    !ANGEL_CLIENT_CODE ||
    !ANGEL_PIN ||
    !ANGEL_TOTP_SECRET
  ) {
    angelStatus = "MISSING_CREDENTIALS";
    console.log("Angel One credentials missing");
    return;
  }

  try {
    const { authenticator } = require("otplib");

    const totp = authenticator.generate(
      ANGEL_TOTP_SECRET
    );

    smartApi = new SmartAPI({
      api_key: ANGEL_API_KEY
    });

    const session = await smartApi.generateSession(
      ANGEL_CLIENT_CODE,
      ANGEL_PIN,
      totp
    );

    if (!session || !session.status || !session.data) {
      throw new Error(
        "Angel One authentication failed"
      );
    }

    const jwtToken = session.data.jwtToken;
    const feedToken = session.data.feedToken;

    webSocket = new WebSocketV2({
      jwttoken: jwtToken,
      apikey: ANGEL_API_KEY,
      clientcode: ANGEL_CLIENT_CODE,
      feedtype: feedToken
    });

    webSocket.on("tick", (data) => {
      lastTick = {
        receivedAt: new Date().toISOString(),
        data
      };

      console.log("Angel One live tick received");
    });

    webSocket.on("error", (error) => {
      angelStatus = "WEBSOCKET_ERROR";
      lastError = error.message;
      console.error("Angel WebSocket error:", error.message);
    });

    webSocket.connect()
      .then(() => {
        angelStatus = "CONNECTED";
        console.log("Angel One WebSocket connected");

        webSocket.fetchData({
          correlationID: "v5_market_feed",
          action: 1,
          mode: 1,
          exchangeType: 1,
          tokens: ["99926000"]
        });
      })
      .catch((error) => {
        angelStatus = "WEBSOCKET_ERROR";
        lastError = error.message;
        console.error("WebSocket connection failed");
      });

  } catch (error) {
    angelStatus = "AUTHENTICATION_FAILED";
    lastError = error.message;
    console.error("Angel One error:", error.message);
  }
}

const PORT = process.env.PORT || 3000;

app.listen(PORT, () => {
  console.log(
    "AI Trading Bot Pro V5 running on port " + PORT
  );

  connectAngelOne();
});
