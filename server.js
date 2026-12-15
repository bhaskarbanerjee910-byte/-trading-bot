
require("dotenv").config();

const express = require("express");
const path = require("path");
const { SmartAPI } = require("smartapi-javascript");

const app = express();

app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

let angelStatus = "NOT_CONNECTED";
let lastError = null;
let sessionExpiresAt = null;

function getEnv(...names) {
  for (const name of names) {
    const value = process.env[name];
    if (value && value.trim()) return value.trim();
  }
  return "";
}

async function connectAngelOne() {
  const apiKey = getEnv("ANGEL_API_KEY");
  const clientCode = getEnv("ANGEL_CLIENT_ID", "ANGEL_CLIENT_CODE");
  const password = getEnv("ANGEL_PASSWORD", "ANGEL_PIN");
  const totpSecret = getEnv("ANGEL_TOTP_SECRET");

  if (!apiKey || !clientCode || !password || !totpSecret) {
    angelStatus = "MISSING_CREDENTIALS";
    lastError = "One or more Angel One environment variables are missing.";
    console.error(lastError);
    return;
  }

  try {
    const { authenticator } = require("otplib");
    const totp = authenticator.generate(
      totpSecret.replace(/\s/g, "")
    );

    const smartApi = new SmartAPI({
      api_key: apiKey
    });

    const session = await smartApi.generateSession(
      clientCode,
      password,
      totp
    );

    if (!session || session.status !== true || !session.data?.jwtToken) {
      throw new Error(
        session?.message ||
        session?.errorcode ||
        "Angel One authentication failed"
      );
    }

    angelStatus = "CONNECTED";
    lastError = null;

    sessionExpiresAt = new Date(
      Date.now() + 8 * 60 * 60 * 1000
    ).toISOString();

    console.log("Angel One authentication successful.");

  } catch (error) {
    angelStatus = "AUTHENTICATION_FAILED";
    lastError = error?.message || "Unknown authentication error";

    console.error(
      "Angel One authentication failed:",
      lastError
    );
  }
}

app.get("/api/status", (req, res) => {
  res.json({
    status: "online",
    app: "AI Trading Bot Pro V4",
    mode: "PAPER_TRADING",
    angelOne: angelStatus,
    lastError,
    sessionExpiresAt,

    dataProviders: {
      angelOneConfigured: Boolean(getEnv("ANGEL_API_KEY")),
      forexConfigured: Boolean(process.env.TWELVE_DATA_API_KEY)
    },

    realOrdersEnabled: false
  });
});

app.get("/api/health", (req, res) => {
  res.json({
    status: "ok"
  });
});

const PORT = process.env.PORT || 3000;

app.listen(PORT, () => {
  console.log(
    "AI Trading Bot Pro V4 running on port " + PORT
  );

  connectAngelOne();
});
