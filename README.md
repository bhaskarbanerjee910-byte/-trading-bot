
# AARADHYA TRADING BOT V18

## Project
Angel One market data monitor with technical indicators and simulated paper trading.

## Features
- NIFTY, BANKNIFTY and SENSEX
- Angel One SmartAPI integration
- Live WebSocket market feed
- 1-minute, 5-minute and 15-minute candle views
- EMA 9, EMA 21 and EMA 50
- RSI 14, MACD, VWAP and ATR
- Technical signal arrows on candle chart
- Paper trading balance: ₹50,000
- Simulated Buy and Sell
- Paper trading history
- Responsive mobile dashboard

## Important Safety
- PAPER TRADING ONLY
- Real broker orders are disabled.
- Signals are estimates, not guaranteed predictions.
- Do not use signals as a guarantee of profit.

## Project Structure

```text
aaradhya-trading-bot/
├── package.json
├── server.js
├── .env.example
├── README.md
└── public/
    └── index.html
```

## Install

```bash
npm install
```

## Start

```bash
npm start
```

## Render Environment Variables

Set these in Render:

```text
ANGEL_API_KEY
ANGEL_CLIENT_ID
ANGEL_PIN
ANGEL_TOTP_SECRET
PAPER_STARTING_BALANCE=50000
DATA_DIR=/var/data
```

Attach a Render Persistent Disk mounted at `/var/data` if you want paper data to survive restarts and deployments.

## Deployment
1. Upload the project files to GitHub.
2. Connect the GitHub repository to Render.
3. Select Web Service.
4. Build Command: `npm install`
5. Start Command: `npm start`
6. Add the required environment variables.
7. Deploy and check `/api/health`.

## Important
Back up old paper trading data before replacing an existing deployment.
The live Angel One connection must be verified using Render logs.
