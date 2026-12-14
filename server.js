
const express = require("express");
const app = express();

app.use(express.static("public"));

app.get("/", (req, res) => {
  res.send(`
    <html>
    <head>
      <title>AI Trading Bot</title>
      <meta name="viewport" content="width=device-width, initial-scale=1">
      <style>
        body {
          background: #101827;
          color: white;
          font-family: Arial;
          text-align: center;
          padding: 25px;
        }
        .card {
          background: #1e293b;
          padding: 20px;
          margin: 15px;
          border-radius: 15px;
        }
        button {
          background: #7c3aed;
          color: white;
          padding: 14px 25px;
          border: 0;
          border-radius: 10px;
        }
      </style>
    </head>
    <body>
      <h1>AI Trading Bot</h1>
      <div class="card">
        <h2>Trading Dashboard</h2>
        <h3>Market: SENSEX</h3>
        <h3>Market: NIFTY 50</h3>
        <h3>Market: BANKNIFTY</h3>
        <p id="status">Bot Status: STOPPED</p>
        <button onclick="startBot()">START DEMO</button>
      </div>
      <script>
        function startBot() {
          document.getElementById("status").innerText =
            "Bot Status: DEMO RUNNING";
        }
      </script>
    </body>
    </html>
  `);
});

const PORT = process.env.PORT || 3000;

app.listen(PORT, () => {
  console.log("Trading Bot Server Running");
});
