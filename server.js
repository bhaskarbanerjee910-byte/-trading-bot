
const express = require("express");
const app = express();

app.get("/", (req, res) => {
res.send(`
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>AI Trading Bot Pro</title>
<style>
*{box-sizing:border-box}
body{margin:0;padding:15px;background:#0b1220;color:white;font-family:Arial}
h1{text-align:center;color:#a78bfa}
.card{background:#172338;padding:18px;border-radius:14px;margin:14px 0}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:10px}
.box{background:#263650;padding:14px;border-radius:10px}
.value{font-size:23px;color:#a78bfa;font-weight:bold}
button,select,input{padding:13px;border:0;border-radius:9px;margin:5px;font-size:15px}
button{background:#7c3aed;color:white;font-weight:bold}
.stop{background:#dc3545}
.buy{background:#15803d}
.sell{background:#b45309}
input,select{background:#263650;color:white;width:100%}
small{color:#aab6c8}
</style>
</head>
<body>

<h1>AI TRADING BOT PRO</h1>
<p style="text-align:center;color:#94a3b8">DEMO AUTO RISK SYSTEM</p>

<div class="card">
<h3>Select Market</h3>
<select id="market">
<option>NIFTY 50</option>
<option>BANKNIFTY</option>
<option>SENSEX</option>
</select>
</div>

<div class="card">
<h3>Bot Control</h3>
<p id="status">STOPPED</p>
<button onclick="startBot()">START DEMO</button>
<button class="stop" onclick="stopBot()">STOP</button>
</div>

<div class="grid">
<div class="box"><small>Demo Price</small><div class="value" id="price">25000</div></div>
<div class="box"><small>Total P/L</small><div class="value" id="pnl">₹0</div></div>
<div class="box"><small>Total Trades</small><div class="value" id="trades">0</div></div>
<div class="box"><small>Signal</small><div class="value" id="signal">WAIT</div></div>
</div>

<div class="card">
<h3>Risk Settings</h3>
<label>Stop Loss (%)</label>
<input id="sl" type="number" value="1" min="0.1" max="5" step="0.1">
<label>Target (%)</label>
<input id="target" type="number" value="2" min="0.1" max="10" step="0.1">
<p><small>Demo only. Settings apply to simulated trades.</small></p>
</div>

<div class="card">
<h3>Demo Trading</h3>
<button class="buy" onclick="trade('BUY')">DEMO BUY</button>
<button class="sell" onclick="trade('SELL')">DEMO SELL</button>
<button class="stop" onclick="closePosition()">CLOSE POSITION</button>
<p id="position">Position: NONE</p>
<p id="risk">Stop Loss: -- | Target: --</p>
</div>

<div class="card">
<h3>Trade History</h3>
<div id="history">No trades yet.</div>
</div>

<div class="card">
<h3>Activity</h3>
<div id="log">Ready for demo.</div>
</div>

<script>
let running=false;
let timer=null;
let price=25000;
let pnl=0;
let trades=0;
let position=null;
let entry=0;
let stopPrice=0;
let targetPrice=0;
let history=[];

function log(t){
document.getElementById("log").innerHTML =
t+"<br>"+document.getElementById("log").innerHTML;
}

function update(){
document.getElementById("price").innerText=price.toFixed(2);
document.getElementById("pnl").innerText="₹"+pnl.toFixed(2);
document.getElementById("trades").innerText=trades;
}

function startBot(){
if(running)return;
running=true;
document.getElementById("status").innerText="DEMO RUNNING";
log("Demo started");
timer=setInterval(()=>{
price+=(Math.random()-0.5)*30;
let s=Math.random();
document.getElementById("signal").innerText=
s>0.55?"BUY":s<0.45?"SELL":"WAIT";
checkRisk();
update();
},1000);
}

function stopBot(){
running=false;
clearInterval(timer);
document.getElementById("status").innerText="STOPPED";
log("Demo stopped");
}

function trade(type){
if(!running){log("Start demo first");return;}
if(position){log("Close existing position first");return;}

let sl=Number(document.getElementById("sl").value);
let tg=Number(document.getElementById("target").value);

if(!sl||!tg||sl<=0||tg<=0||sl>5||tg>10){
log("Invalid risk settings");
return;
}

position=type;
entry=price;

if(type==="BUY"){
stopPrice=entry*(1-sl/100);
targetPrice=entry*(1+tg/100);
}else{
stopPrice=entry*(1+sl/100);
targetPrice=entry*(1-tg/100);
}

document.getElementById("position").innerText=
"Position: "+type+" @ "+entry.toFixed(2);

document.getElementById("risk").innerText=
"Stop Loss: "+stopPrice.toFixed(2)+
" | Target: "+targetPrice.toFixed(2);

trades++;
log("Demo "+type+" opened");
update();
}

function checkRisk(){
if(!position)return;

let hit=false;
let reason="";

if(position==="BUY"){
if(price<=stopPrice){hit=true;reason="STOP LOSS";}
if(price>=targetPrice){hit=true;reason="TARGET";}
}else{
if(price>=stopPrice){hit=true;reason="STOP LOSS";}
if(price<=targetPrice){hit=true;reason="TARGET";}
}

if(hit){
closePosition(reason);
}
}

function closePosition(reason="MANUAL CLOSE"){
if(!position)return;

let result=position==="BUY"?price-entry:entry-price;
pnl+=result;

history.unshift(
reason+" | "+position+" | P/L ₹"+result.toFixed(2)
);

document.getElementById("history").innerHTML=
history.slice(0,10).join("<br>");

log(reason+" | P/L ₹"+result.toFixed(2));

position=null;
document.getElementById("position").innerText="Position: NONE";
document.getElementById("risk").innerText="Stop Loss: -- | Target: --";
update();
}

document.getElementById("market").onchange=function(){
price=this.value==="NIFTY 50"?25000:
this.value==="BANKNIFTY"?55000:80000;
update();
log("Market changed: "+this.value);
};

update();
</script>
</body>
</html>
`);
});

const PORT=process.env.PORT||3000;
app.listen(PORT,()=>console.log("AI Trading Bot Pro Running"));
