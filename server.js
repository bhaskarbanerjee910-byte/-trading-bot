
const express = require("express");
const app = express();

app.get("/", (req, res) => {
res.send(`
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>AI Trading Bot</title>
<style>
*{box-sizing:border-box}
body{
margin:0;background:#0b1220;color:white;
font-family:Arial;padding:15px;
}
h1{color:#a78bfa;text-align:center}
.card{
background:#172338;padding:18px;
border-radius:14px;margin:14px 0;
}
select,button{
padding:13px;border:0;border-radius:9px;
margin:5px;font-size:15px;
}
select{width:100%;background:#263650;color:white}
button{background:#7c3aed;color:white;font-weight:bold}
.stop{background:#dc3545}
.buy{background:#15803d}
.sell{background:#b45309}
.value{font-size:25px;font-weight:bold;color:#a78bfa}
small{color:#aab6c8}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:10px}
.box{background:#263650;padding:14px;border-radius:10px}
#log{font-size:13px;line-height:1.8;color:#cbd5e1}
</style>
</head>
<body>

<h1>AI TRADING BOT</h1>
<p style="text-align:center;color:#94a3b8">
DEMO TRADING DASHBOARD
</p>

<div class="card">
<h2>Market Selection</h2>
<select id="market">
<option>NIFTY 50</option>
<option>BANKNIFTY</option>
<option>SENSEX</option>
</select>
</div>

<div class="card">
<h2>Bot Control</h2>
<p id="status">Bot Status: STOPPED</p>
<button onclick="startBot()">START DEMO</button>
<button class="stop" onclick="stopBot()">STOP BOT</button>
<p><small>Demo prices only. Not live market data.</small></p>
</div>

<div class="grid">
<div class="box">
<small>Demo Price</small>
<div class="value" id="price">25000.00</div>
</div>
<div class="box">
<small>Demo P/L</small>
<div class="value" id="pnl">₹0.00</div>
</div>
<div class="box">
<small>Total Trades</small>
<div class="value" id="trades">0</div>
</div>
<div class="box">
<small>Signal</small>
<div class="value" id="signal">WAIT</div>
</div>
</div>

<div class="card">
<h2>Demo Trading</h2>
<button class="buy" onclick="trade('BUY')">DEMO BUY</button>
<button class="sell" onclick="trade('SELL')">DEMO SELL</button>
<p id="position">Position: NONE</p>
</div>

<div class="card">
<h2>Risk Management</h2>
<p>Demo Stop Loss: 1%</p>
<p>Demo Target: 2%</p>
<p>Real orders: DISABLED</p>
</div>

<div class="card">
<h2>Activity Log</h2>
<div id="log">Bot is waiting...</div>
</div>

<script>
let running = false;
let timer = null;
let price = 25000;
let pnl = 0;
let trades = 0;
let position = null;
let entry = 0;

function log(message){
const box = document.getElementById("log");
box.innerHTML = message + "<br>" + box.innerHTML;
}

function update(){
document.getElementById("price").innerText =
price.toFixed(2);

document.getElementById("pnl").innerText =
"₹" + pnl.toFixed(2);

document.getElementById("trades").innerText =
trades;
}

function startBot(){
if(running)return;

running = true;
document.getElementById("status").innerText =
"Bot Status: DEMO RUNNING";

log("Demo simulator started");

timer = setInterval(()=>{
if(!running)return;

price += (Math.random()-0.5)*30;

let signal = Math.random();

document.getElementById("signal").innerText =
signal > 0.55 ? "BUY" :
signal < 0.45 ? "SELL" : "WAIT";

update();
},1500);
}

function stopBot(){
running = false;
clearInterval(timer);
document.getElementById("status").innerText =
"Bot Status: STOPPED";

log("Demo simulator stopped");
}

function trade(type){
if(!running){
log("Start Demo first");
return;
}

if(position){
log("Close existing demo position first");
return;
}

position = type;
entry = price;

document.getElementById("position").innerText =
"Position: " + type + " @ " + entry.toFixed(2);

trades++;
log("Demo " + type + " at " + entry.toFixed(2));

update();
}

function closePosition(){
if(!position)return;

let result = position === "BUY"
? price-entry
: entry-price;

pnl += result;

log("Demo position closed. P/L: ₹" + result.toFixed(2));

position = null;

document.getElementById("position").innerText =
"Position: NONE";

update();
}

document.getElementById("market").addEventListener(
"change",function(){
price = this.value === "NIFTY 50" ? 25000 :
this.value === "BANKNIFTY" ? 55000 : 80000;

log("Market changed: " + this.value);
update();
});

document.querySelector(".card:nth-of-type(4)");

const closeButton = document.createElement("button");
closeButton.innerText = "CLOSE DEMO POSITION";
closeButton.onclick = closePosition;
document.querySelector("#position").after(closeButton);

update();
</script>

</body>
</html>
`);
});

const PORT = process.env.PORT || 3000;

app.listen(PORT, () => {
console.log("Trading Bot Server Running on " + PORT);
});
