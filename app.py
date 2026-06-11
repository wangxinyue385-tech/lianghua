"""
BTC残差均值回归策略
- 剥离BTC beta后，交易山寨币的超涨/超跌残差
- 每30分钟扫描一次，z-score > 2.0 开仓，回归0附近平仓
- 部署：Render + GitHub
"""

from __future__ import annotations
import hashlib, hmac, json, logging, os, sqlite3, threading, time, urllib.error, urllib.request
from contextlib import contextmanager
from decimal import Decimal, ROUND_DOWN
from urllib.parse import urlencode
from flask import Flask, jsonify, render_template_string, request

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

app = Flask(__name__)

# ===== 配置 =====
BINANCE_REST   = os.environ.get("BINANCE_REST", "https://fapi.binance.com")
EXECUTION_MODE = os.environ.get("EXECUTION_MODE", "paper")   # paper | live
API_KEY        = os.environ.get("BINANCE_API_KEY", "")
API_SECRET     = os.environ.get("BINANCE_API_SECRET", "")
PAPER_BALANCE  = float(os.environ.get("PAPER_BALANCE", "100"))
ORDER_USDT     = float(os.environ.get("ORDER_USDT", "10"))
LEVERAGE       = int(os.environ.get("LEVERAGE", "3"))
MAX_POSITIONS  = int(os.environ.get("MAX_POSITIONS", "6"))
ZSCORE_ENTRY   = float(os.environ.get("ZSCORE_ENTRY", "2.0"))
ZSCORE_EXIT    = float(os.environ.get("ZSCORE_EXIT", "0.5"))
LOOKBACK       = int(os.environ.get("LOOKBACK", "20"))       # 回归用的K线数
SCAN_INTERVAL  = int(os.environ.get("SCAN_INTERVAL", "1800")) # 秒，默认30分钟
HARD_STOP_PCT  = float(os.environ.get("HARD_STOP_PCT", "-8.0"))  # 保证金亏损%
TAKE_PROFIT_PCT= float(os.environ.get("TAKE_PROFIT_PCT", "5.0")) # 保证金盈利%
TAKER_FEE      = 0.0005
SLIPPAGE       = 0.0003
DB_PATH        = os.environ.get("DB_PATH", "residual.db")

# 监控币种池（高流动性山寨，排除BTC/ETH本身）
WATCH_SYMBOLS = [
    s.strip().upper()
    for s in os.environ.get("WATCH_SYMBOLS",
        "SOLUSDT,BNBUSDT,XRPUSDT,DOGEUSDT,ADAUSDT,AVAXUSDT,"
        "LINKUSDT,SUIUSDT,TRXUSDT,NEARUSDT,DOTUSDT,UNIUSDT,"
        "AAVEUSDT,LTCUSDT,OPUSDT,ARBUSDT,INJUSDT,APTUSDT,"
        "SEIUSDT,RUNEUSDT,1000PEPEUSDT,WIFUSDT,BNXUSDT"
    ).split(",") if s.strip()
]

# ===== DB =====
_db_lock = threading.Lock()

@contextmanager
def _db():
    with _db_lock:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
        finally:
            conn.close()

def init_db():
    with _db() as conn:
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS positions (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol      TEXT NOT NULL UNIQUE,
            side        TEXT NOT NULL,
            entry_price REAL,
            entry_z     REAL,
            margin      REAL,
            notional    REAL,
            qty         REAL,
            opened_at   INTEGER,
            order_id    TEXT,
            paper       INTEGER DEFAULT 1
        );
        CREATE TABLE IF NOT EXISTS trades (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            ts          INTEGER,
            symbol      TEXT,
            side        TEXT,
            entry_price REAL,
            exit_price  REAL,
            entry_z     REAL,
            exit_z      REAL,
            margin      REAL,
            realized    REAL,
            fee         REAL,
            reason      TEXT,
            paper       INTEGER DEFAULT 1,
            created_at  TEXT DEFAULT (datetime('now'))
        );
        CREATE TABLE IF NOT EXISTS signals (
            id       INTEGER PRIMARY KEY AUTOINCREMENT,
            ts       INTEGER,
            symbol   TEXT,
            zscore   REAL,
            beta     REAL,
            residual REAL,
            action   TEXT,
            created_at TEXT DEFAULT (datetime('now'))
        );
        CREATE INDEX IF NOT EXISTS idx_trades_ts ON trades(ts);
        CREATE INDEX IF NOT EXISTS idx_signals_ts ON signals(ts);
        """)
        conn.commit()

# ===== 状态 =====
_state = {
    "paper_cash":    PAPER_BALANCE,
    "paper_positions": {},   # symbol -> dict
    "last_scan":     0,
    "scan_count":    0,
    "events":        [],
    "last_prices":   {},
    "last_zscores":  {},
    "running":       False,
}
_state_lock = threading.Lock()

def _event(msg: str, level: str = "info"):
    ts = int(time.time() * 1000)
    entry = {"ts": ts, "msg": msg, "level": level}
    with _state_lock:
        _state["events"].insert(0, entry)
        _state["events"] = _state["events"][:200]
    log.info(msg) if level == "info" else log.warning(msg)

# ===== Binance REST =====
def _public_get(path: str, params: dict = {}) -> dict | list:
    url = BINANCE_REST + path + ("?" + urlencode(params) if params else "")
    req = urllib.request.Request(url, headers={"User-Agent": "residual-bot/1.0"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read())

def _signed_post(path: str, params: dict) -> dict:
    params["timestamp"] = int(time.time() * 1000)
    query = urlencode(params)
    sig = hmac.new(API_SECRET.encode(), query.encode(), hashlib.sha256).hexdigest()
    query += "&signature=" + sig
    req = urllib.request.Request(
        BINANCE_REST + path,
        data=query.encode(),
        headers={"X-MBX-APIKEY": API_KEY, "Content-Type": "application/x-www-form-urlencoded"},
        method="POST"
    )
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read())

def _round_qty(symbol: str, qty: float) -> str:
    try:
        info = _public_get("/fapi/v1/exchangeInfo")
        for s in info.get("symbols", []):
            if s["symbol"] == symbol:
                for f in s.get("filters", []):
                    if f["filterType"] == "LOT_SIZE":
                        step = Decimal(f["stepSize"])
                        return str(Decimal(str(qty)).quantize(step, rounding=ROUND_DOWN))
    except Exception:
        pass
    return str(round(qty, 3))

def _get_mark_price(symbol: str) -> float:
    try:
        data = _public_get("/fapi/v1/premiumIndex", {"symbol": symbol})
        return float(data.get("markPrice") or data.get("indexPrice") or 0)
    except Exception:
        return _state["last_prices"].get(symbol, 0)

# ===== 核心：BTC残差计算 =====
def _fetch_returns(symbol: str, interval: str = "30m", limit: int = 50) -> list[float]:
    try:
        data = _public_get("/fapi/v1/klines", {"symbol": symbol, "interval": interval, "limit": limit})
        closes = [float(d[4]) for d in data]
        rets = [(closes[i] - closes[i-1]) / closes[i-1] for i in range(1, len(closes))]
        return rets
    except Exception:
        return []

def _calc_zscore(symbol: str) -> dict | None:
    """
    计算 symbol 相对 BTC 的残差 z-score
    步骤：
    1. 拉 symbol 和 BTC 的 30m K线收益率
    2. OLS 回归：alt_ret = alpha + beta * btc_ret + residual
    3. 对残差做 z-score 标准化（滚动20期）
    """
    btc_rets = _fetch_returns("BTCUSDT", "30m", LOOKBACK + 5)
    alt_rets = _fetch_returns(symbol,    "30m", LOOKBACK + 5)
    if len(btc_rets) < LOOKBACK or len(alt_rets) < LOOKBACK:
        return None

    # 对齐长度
    n = min(len(btc_rets), len(alt_rets), LOOKBACK)
    x = btc_rets[-n:]
    y = alt_rets[-n:]

    # OLS: beta = cov(x,y)/var(x)
    x_mean = sum(x) / n
    y_mean = sum(y) / n
    cov = sum((x[i] - x_mean) * (y[i] - y_mean) for i in range(n)) / n
    var = sum((xi - x_mean) ** 2 for xi in x) / n
    if var < 1e-10:
        return None
    beta  = cov / var
    alpha = y_mean - beta * x_mean

    # 残差序列
    residuals = [y[i] - (alpha + beta * x[i]) for i in range(n)]
    res_mean  = sum(residuals) / n
    res_std   = (sum((r - res_mean) ** 2 for r in residuals) / n) ** 0.5
    if res_std < 1e-8:
        return None

    latest_residual = residuals[-1]
    zscore = (latest_residual - res_mean) / res_std

    # 获取当前价格
    try:
        price_data = _public_get("/fapi/v1/ticker/price", {"symbol": symbol})
        price = float(price_data.get("price") or 0)
        _state["last_prices"][symbol] = price
    except Exception:
        price = _state["last_prices"].get(symbol, 0)

    return {
        "symbol":   symbol,
        "zscore":   round(zscore, 3),
        "beta":     round(beta, 4),
        "residual": round(latest_residual, 6),
        "price":    price,
    }

# ===== 模拟盘 =====
def _paper_open(symbol: str, side: str, price: float, zscore: float):
    with _state_lock:
        if symbol in _state["paper_positions"]:
            return
        if len(_state["paper_positions"]) >= MAX_POSITIONS:
            return
        margin   = ORDER_USDT
        notional = margin * LEVERAGE
        qty      = notional / price if price > 0 else 0
        fee      = notional * TAKER_FEE
        _state["paper_cash"] -= (margin + fee)
        _state["paper_positions"][symbol] = {
            "symbol":      symbol,
            "side":        side,
            "entry_price": price,
            "entry_z":     zscore,
            "margin":      margin,
            "notional":    notional,
            "qty":         qty,
            "fee_paid":    fee,
            "opened_at":   int(time.time() * 1000),
        }
    _event(f"[模拟开仓] {symbol} {side} @ {price:.4f}  z={zscore:.2f}  margin={margin}U")

def _paper_close(symbol: str, reason: str, exit_z: float = 0.0):
    with _state_lock:
        pos = _state["paper_positions"].pop(symbol, None)
    if not pos:
        return
    exit_price = _get_mark_price(symbol)
    if exit_price <= 0:
        exit_price = pos["entry_price"]
    entry = pos["entry_price"]
    qty   = pos["qty"]
    side  = pos["side"]
    gross = (exit_price - entry) * qty * (1 if side == "LONG" else -1)
    fee   = pos["notional"] * TAKER_FEE + pos.get("fee_paid", 0)
    slip  = pos["notional"] * SLIPPAGE
    net   = gross - fee - slip
    with _state_lock:
        _state["paper_cash"] += pos["margin"] + net

    with _db() as conn:
        conn.execute("""
            INSERT INTO trades (ts,symbol,side,entry_price,exit_price,entry_z,exit_z,margin,realized,fee,reason,paper)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,1)
        """, (int(time.time()*1000), symbol, side, entry, exit_price,
              pos["entry_z"], exit_z, pos["margin"], round(net,4), round(fee,4), reason))
        conn.commit()
    _event(f"[模拟平仓] {symbol} {reason}  净利 {net:+.4f}U  exit_z={exit_z:.2f}")

# ===== 真实下单 =====
def _live_open(symbol: str, side: str, price: float, zscore: float):
    try:
        _signed_post("/fapi/v1/leverage", {"symbol": symbol, "leverage": LEVERAGE})
        order_side = "BUY" if side == "LONG" else "SELL"
        qty = _round_qty(symbol, ORDER_USDT * LEVERAGE / price)
        order = _signed_post("/fapi/v1/order", {
            "symbol": symbol, "side": order_side,
            "type": "MARKET", "quantity": qty,
        })
        with _db() as conn:
            conn.execute("""
                INSERT OR REPLACE INTO positions
                (symbol,side,entry_price,entry_z,margin,notional,qty,opened_at,order_id,paper)
                VALUES (?,?,?,?,?,?,?,?,?,0)
            """, (symbol, side, price, zscore, ORDER_USDT,
                  ORDER_USDT * LEVERAGE, float(qty),
                  int(time.time()*1000), str(order.get("orderId",""))))
            conn.commit()
        _event(f"[真实开仓] {symbol} {side} @ {price:.4f}  z={zscore:.2f}")
    except Exception as e:
        _event(f"[开仓失败] {symbol}: {e}", "warn")

def _live_close(symbol: str, reason: str, exit_z: float = 0.0):
    try:
        with _db() as conn:
            row = conn.execute("SELECT * FROM positions WHERE symbol=? AND paper=0", (symbol,)).fetchone()
        if not row:
            return
        pos = dict(row)
        close_side = "SELL" if pos["side"] == "LONG" else "BUY"
        qty = _round_qty(symbol, abs(float(pos["qty"])))
        _signed_post("/fapi/v1/order", {
            "symbol": symbol, "side": close_side,
            "type": "MARKET", "quantity": qty, "reduceOnly": "true",
        })
        exit_price = _get_mark_price(symbol)
        gross = (exit_price - pos["entry_price"]) * pos["qty"] * (1 if pos["side"] == "LONG" else -1)
        fee   = pos["notional"] * TAKER_FEE * 2
        net   = gross - fee
        with _db() as conn:
            conn.execute("DELETE FROM positions WHERE symbol=? AND paper=0", (symbol,))
            conn.execute("""
                INSERT INTO trades (ts,symbol,side,entry_price,exit_price,entry_z,exit_z,margin,realized,fee,reason,paper)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,0)
            """, (int(time.time()*1000), symbol, pos["side"], pos["entry_price"], exit_price,
                  pos["entry_z"], exit_z, pos["margin"], round(net,4), round(fee,4), reason))
            conn.commit()
        _event(f"[真实平仓] {symbol} {reason}  净利 {net:+.4f}U")
    except Exception as e:
        _event(f"[平仓失败] {symbol}: {e}", "warn")

# ===== 扫描主逻辑 =====
def _scan():
    _event(f"开始扫描 {len(WATCH_SYMBOLS)} 个币种...")
    results = []
    for sym in WATCH_SYMBOLS:
        try:
            r = _calc_zscore(sym)
            if r:
                results.append(r)
                _state["last_zscores"][sym] = r["zscore"]
                with _db() as conn:
                    conn.execute(
                        "INSERT INTO signals (ts,symbol,zscore,beta,residual,action) VALUES (?,?,?,?,?,?)",
                        (int(time.time()*1000), sym, r["zscore"], r["beta"], r["residual"], "scan")
                    )
                    conn.commit()
        except Exception as e:
            log.warning(f"扫描 {sym} 失败: {e}")
        time.sleep(0.15)  # 避免触发频率限制

    is_paper = EXECUTION_MODE == "paper"

    # 检查现有持仓是否需要平仓
    if is_paper:
        open_syms = list(_state["paper_positions"].keys())
    else:
        with _db() as conn:
            rows = conn.execute("SELECT symbol,side,entry_price,margin FROM positions WHERE paper=0").fetchall()
        open_syms = [dict(r)["symbol"] for r in rows]

    for sym in open_syms:
        z_data = next((r for r in results if r["symbol"] == sym), None)
        if not z_data:
            continue
        z = z_data["zscore"]
        price = z_data["price"]

        # 获取持仓信息
        if is_paper:
            pos = _state["paper_positions"].get(sym)
        else:
            with _db() as conn:
                row = conn.execute("SELECT * FROM positions WHERE symbol=? AND paper=0", (sym,)).fetchone()
            pos = dict(row) if row else None

        if not pos:
            continue

        side   = pos["side"]
        entry  = pos["entry_price"]
        margin = pos["margin"]
        pnl_pct = ((price - entry) / entry * (1 if side == "LONG" else -1)) * LEVERAGE * 100

        reason = None
        # z-score 回归到出场区间
        if side == "LONG"  and z >= -ZSCORE_EXIT: reason = f"z回归 {z:.2f}"
        if side == "SHORT" and z <=  ZSCORE_EXIT: reason = f"z回归 {z:.2f}"
        # 硬止损
        if pnl_pct <= HARD_STOP_PCT:  reason = f"硬止损 {pnl_pct:.1f}%"
        # 止盈
        if pnl_pct >= TAKE_PROFIT_PCT: reason = f"止盈 {pnl_pct:.1f}%"

        if reason:
            if is_paper: _paper_close(sym, reason, z)
            else:        _live_close(sym, reason, z)

    # 寻找新信号
    current_open = set(_state["paper_positions"].keys()) if is_paper else set(open_syms)
    for r in sorted(results, key=lambda x: abs(x["zscore"]), reverse=True):
        sym = r["symbol"]
        z   = r["zscore"]
        if sym in current_open:
            continue
        n_open = len(_state["paper_positions"]) if is_paper else len(current_open)
        if n_open >= MAX_POSITIONS:
            break
        price = r["price"]
        if price <= 0:
            continue

        # 入场：残差极端则做反向（均值回归）
        if z <= -ZSCORE_ENTRY:   # 超跌 → 做多
            if is_paper: _paper_open(sym, "LONG",  price, z)
            else:        _live_open(sym,  "LONG",  price, z)
            current_open.add(sym)
        elif z >= ZSCORE_ENTRY:  # 超涨 → 做空
            if is_paper: _paper_open(sym, "SHORT", price, z)
            else:        _live_open(sym,  "SHORT", price, z)
            current_open.add(sym)

    _state["last_scan"]  = int(time.time())
    _state["scan_count"] += 1
    _event(f"扫描完成，有效信号 {len(results)} 个，当前持仓 {len(current_open)} 个")

def _scan_loop():
    _state["running"] = True
    while _state["running"]:
        try:
            _scan()
        except Exception as e:
            _event(f"扫描异常: {e}", "warn")
        time.sleep(SCAN_INTERVAL)

# ===== Flask 路由 =====
@app.route("/")
def index():
    return render_template_string(HTML)

@app.route("/health")
def health():
    return jsonify({"ok": True, "mode": EXECUTION_MODE, "scan_count": _state["scan_count"]})

@app.route("/api/status")
def status():
    with _state_lock:
        positions = list(_state["paper_positions"].values()) if EXECUTION_MODE == "paper" else []
    with _db() as conn:
        trades = [dict(r) for r in conn.execute(
            "SELECT * FROM trades ORDER BY ts DESC LIMIT 100").fetchall()]
        if EXECUTION_MODE == "live":
            rows = conn.execute("SELECT * FROM positions WHERE paper=0").fetchall()
            positions = [dict(r) for r in rows]

    wins   = [t for t in trades if t["realized"] > 0]
    losses = [t for t in trades if t["realized"] < 0]
    net    = sum(t["realized"] for t in trades)
    pf     = abs(sum(t["realized"] for t in wins)) / abs(sum(t["realized"] for t in losses) or 1e-9)

    return jsonify({
        "mode":          EXECUTION_MODE,
        "paper_cash":    round(_state["paper_cash"], 4),
        "equity":        round(_state["paper_cash"] + sum(p.get("margin",0) for p in positions), 4),
        "positions":     positions,
        "last_scan":     _state["last_scan"],
        "scan_count":    _state["scan_count"],
        "zscores":       _state["last_zscores"],
        "events":        _state["events"][:50],
        "stats": {
            "total_trades": len(trades),
            "wins":   len(wins),
            "losses": len(losses),
            "net":    round(net, 4),
            "win_rate": round(len(wins)/max(len(trades),1)*100, 1),
            "profit_factor": round(pf, 2),
        },
        "recent_trades": trades[:20],
    })

@app.route("/api/scan", methods=["POST"])
def trigger_scan():
    threading.Thread(target=_scan, daemon=True).start()
    return jsonify({"ok": True, "msg": "扫描已触发"})

@app.route("/api/close/<symbol>", methods=["POST"])
def close_position(symbol):
    symbol = symbol.upper()
    if EXECUTION_MODE == "paper":
        _paper_close(symbol, "手动平仓")
    else:
        _live_close(symbol, "手动平仓")
    return jsonify({"ok": True})

# ===== 前端 HTML =====
HTML = """
<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>BTC残差策略</title>
<style>
  *{box-sizing:border-box;margin:0;padding:0}
  body{font-family:Inter,-apple-system,sans-serif;background:#f0f4f8;color:#1a202c;font-size:14px}
  .top{background:#1a202c;color:#fff;padding:14px 20px;display:flex;align-items:center;justify-content:space-between}
  .top h1{font-size:16px;font-weight:800}
  .top .mode{background:#2d3748;padding:4px 10px;border-radius:20px;font-size:12px}
  .page{max-width:1200px;margin:0 auto;padding:16px}
  .grid{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin-bottom:16px}
  .card{background:#fff;border-radius:10px;padding:14px;border:1px solid #e2e8f0}
  .card .label{color:#718096;font-size:11px;font-weight:700;margin-bottom:6px}
  .card .value{font-size:22px;font-weight:900;color:#1a202c}
  .card .sub{color:#a0aec0;font-size:11px;margin-top:4px}
  .up{color:#276749} .down{color:#9b2c2c}
  .section{background:#fff;border-radius:10px;border:1px solid #e2e8f0;margin-bottom:12px;overflow:hidden}
  .section-head{padding:12px 16px;background:#f7fafc;border-bottom:1px solid #e2e8f0;font-weight:800;display:flex;justify-content:space-between;align-items:center}
  table{width:100%;border-collapse:collapse}
  th{text-align:left;padding:10px 14px;color:#718096;font-size:11px;font-weight:700;background:#f7fafc;border-bottom:1px solid #e2e8f0}
  td{padding:10px 14px;border-bottom:1px solid #f0f4f8}
  .badge{display:inline-block;padding:3px 8px;border-radius:5px;font-size:11px;font-weight:800}
  .badge.long{background:#c6f6d5;color:#276749}
  .badge.short{background:#fed7d7;color:#9b2c2c}
  .btn{border:none;padding:6px 12px;border-radius:6px;cursor:pointer;font-size:12px;font-weight:700}
  .btn-scan{background:#1a202c;color:#fff}
  .btn-close{background:#fed7d7;color:#9b2c2c}
  .event{padding:8px 14px;border-bottom:1px solid #f0f4f8;font-size:12px;color:#4a5568}
  .event.warn{color:#c05621}
  .zscore-bar{display:inline-block;width:60px;height:8px;background:#e2e8f0;border-radius:4px;vertical-align:middle;margin-left:6px;position:relative}
  .zscore-fill{height:100%;border-radius:4px;position:absolute}
</style>
</head>
<body>
<div class="top">
  <h1>📈 BTC残差均值回归策略</h1>
  <div style="display:flex;gap:10px;align-items:center">
    <span class="mode" id="modeLabel">加载中...</span>
    <button class="btn btn-scan" onclick="triggerScan()">立即扫描</button>
  </div>
</div>
<div class="page">
  <div class="grid">
    <div class="card"><div class="label">权益</div><div class="value" id="equity">--</div><div class="sub">起始 $100</div></div>
    <div class="card"><div class="label">总盈亏</div><div class="value" id="netPnl">--</div><div class="sub" id="winRate">胜率 --</div></div>
    <div class="card"><div class="label">当前持仓</div><div class="value" id="posCount">--</div><div class="sub">最多 <span id="maxPos">--</span> 个</div></div>
    <div class="card"><div class="label">扫描次数</div><div class="value" id="scanCount">--</div><div class="sub" id="lastScan">上次 --</div></div>
  </div>

  <div class="section">
    <div class="section-head">当前持仓<span id="posNote" style="font-size:12px;color:#718096"></span></div>
    <table><thead><tr><th>币种</th><th>方向</th><th>入场价</th><th>入场Z</th><th>保证金</th><th>操作</th></tr></thead>
    <tbody id="posBody"><tr><td colspan="6" style="color:#a0aec0;padding:20px">暂无持仓</td></tr></tbody></table>
  </div>

  <div style="display:grid;grid-template-columns:1fr 1fr;gap:12px">
    <div class="section">
      <div class="section-head">Z-Score 实时扫描</div>
      <table><thead><tr><th>币种</th><th>Z-Score</th><th>信号</th></tr></thead>
      <tbody id="zBody"><tr><td colspan="3" style="color:#a0aec0;padding:20px">等待扫描...</td></tr></tbody></table>
    </div>
    <div class="section">
      <div class="section-head">最近交易</div>
      <table><thead><tr><th>币种</th><th>方向</th><th>净利</th><th>原因</th></tr></thead>
      <tbody id="tradeBody"><tr><td colspan="4" style="color:#a0aec0;padding:20px">暂无交易</td></tr></tbody></table>
    </div>
  </div>

  <div class="section" style="margin-top:12px">
    <div class="section-head">运行日志</div>
    <div id="eventList" style="max-height:200px;overflow:auto"></div>
  </div>
</div>

<script>
function fmt(v,d=2){return v===null||v===undefined?"--":Number(v).toFixed(d)}
function signed(v){const n=Number(v||0);return (n>0?"+":"")+n.toFixed(4)}
function cls(v){return Number(v||0)>=0?"up":"down"}
async function load(){
  try{
    const d=await fetch("/api/status").then(r=>r.json());
    document.getElementById("modeLabel").textContent=d.mode==="paper"?"本地模拟盘":"真实交易";
    document.getElementById("equity").textContent="$"+fmt(d.equity);
    const net=d.stats.net||0;
    document.getElementById("netPnl").innerHTML=`<span class="${cls(net)}">${signed(net)}U</span>`;
    document.getElementById("winRate").textContent=`胜率 ${d.stats.win_rate}%  PF ${fmt(d.stats.profit_factor)}`;
    document.getElementById("posCount").textContent=d.positions.length;
    document.getElementById("maxPos").textContent=d.positions.length;
    document.getElementById("scanCount").textContent=d.scan_count;
    if(d.last_scan){
      const ago=Math.round((Date.now()-d.last_scan*1000)/60000);
      document.getElementById("lastScan").textContent=`${ago}分钟前`;
    }

    // 持仓
    const pb=document.getElementById("posBody");
    if(d.positions.length){
      pb.innerHTML=d.positions.map(p=>`<tr>
        <td><b>${p.symbol.replace("USDT","")}</b></td>
        <td><span class="badge ${p.side.toLowerCase()}">${p.side}</span></td>
        <td>$${fmt(p.entry_price,4)}</td>
        <td><span class="${Number(p.entry_z||0)>0?"down":"up"}">${fmt(p.entry_z,2)}</span></td>
        <td>${fmt(p.margin,2)}U</td>
        <td><button class="btn btn-close" onclick="closePos('${p.symbol}')">平仓</button></td>
      </tr>`).join("");
    } else {
      pb.innerHTML='<tr><td colspan="6" style="color:#a0aec0;padding:20px">暂无持仓</td></tr>';
    }

    // Z-Score
    const zb=document.getElementById("zBody");
    const zEntries=Object.entries(d.zscores||{}).sort((a,b)=>Math.abs(b[1])-Math.abs(a[1])).slice(0,15);
    if(zEntries.length){
      zb.innerHTML=zEntries.map(([sym,z])=>{
        const az=Math.abs(z),signal=az>=2?(z<0?"🟢 做多候选":"🔴 做空候选"):(az>=1.5?"👀 观察":"—");
        const barW=Math.min(100,az/3*100);
        const barColor=z<0?"#276749":"#9b2c2c";
        return `<tr><td><b>${sym.replace("USDT","")}</b></td>
        <td><span class="${z<0?"up":"down"}">${fmt(z,2)}</span>
          <div class="zscore-bar"><div class="zscore-fill" style="width:${barW}%;background:${barColor}"></div></div>
        </td>
        <td style="font-size:12px">${signal}</td></tr>`;
      }).join("");
    }

    // 交易记录
    const tb=document.getElementById("tradeBody");
    if(d.recent_trades.length){
      tb.innerHTML=d.recent_trades.slice(0,10).map(t=>`<tr>
        <td><b>${t.symbol.replace("USDT","")}</b></td>
        <td><span class="badge ${t.side.toLowerCase()}">${t.side}</span></td>
        <td><span class="${cls(t.realized)}">${signed(t.realized)}U</span></td>
        <td style="color:#718096;font-size:11px">${t.reason||"--"}</td>
      </tr>`).join("");
    }

    // 事件日志
    document.getElementById("eventList").innerHTML=(d.events||[]).map(e=>
      `<div class="event ${e.level||""}">${new Date(e.ts).toLocaleTimeString()} ${e.msg}</div>`
    ).join("");
  }catch(e){console.error(e)}
}
async function triggerScan(){
  await fetch("/api/scan",{method:"POST"});
  setTimeout(load,2000);
}
async function closePos(sym){
  await fetch("/api/close/"+sym,{method:"POST"});
  setTimeout(load,1000);
}
load();
setInterval(load,10000);
</script>
</body>
</html>
"""

# ===== 启动 =====
init_db()
_event(f"系统启动  模式={EXECUTION_MODE}  扫描间隔={SCAN_INTERVAL}s  入场Z={ZSCORE_ENTRY}")
threading.Thread(target=_scan_loop, daemon=True).start()

if __name__ == "__main__":
    port = int(os.environ.get("PORT", "5000"))
    app.run(host="0.0.0.0", port=port, threaded=True)
