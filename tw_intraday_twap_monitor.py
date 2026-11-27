#!/usr/bin/env python3
"""
台股盤中江波圖（TWAP 均價線）× 期貨即時 × v5.1 雙軌監控腳本
================================================================
- 零第三方套件相依（Python 3 標準函式庫 + curl 自動回退）
- 接上三組官方盤中端點（嚴格遵守台股資料 API 實戰避坑規則）：
  1. TWSE MIS 即時報價：https://mis.twse.com.tw/stock/api/getStockInfo.jsp
     - 每批強制 <= 25 檔（避免一次百檔斷線）
     - 優先讀取巢狀 trade.z，才回退頂層 z（避開 z="-" 陷阱）
     - 自動帶入 tse_t00.tw（加權）、otc_o00.tw（櫃買）與 u/w 漲跌停價
  2. TPEx 上櫃 1 分鐘盤中江波：https://info.tpex.org.tw/api/mktRT
     - 自動剔除 t=090000 昨收占位棒，正確納入 t=999999 收盤棒，精算盤中均價線 (TWAP)
  3. TAIFEX 期貨即時報價：POST https://mis.taifex.com.tw/futures/api/getQuoteList
     - 自動跟隨 302 並重新 POST，僅取前 50 筆（約 30 KB，不拉 4,245 筆全表）
     - 支援台指期近月 (TXF) 與個股期 (SRF/QFF)，妥善處理 17:25 夜盤前 RtCode=2
- 雙軌輸出：
  - 自動讀取本地 tw_full_market_db.json 與凍結版 screener_engine.py（唯讀不改動）
  - 輸出「江波均價乖離（均價之上+上漲 vs 上漲但破均價）」＋「v5.1 行動燈號與 6 級距點位」Markdown 表格

使用方式：
  1. 單次盤中掃描（支援上市／上櫃混搭，並同時查台指期）：
     python3 tw_intraday_twap_monitor.py --codes 3653,7827,1216,7765,6902,2330,3491 --futures

  2. 盤中每 5 分鐘輪詢累計上市 TWAP（需本機／台灣 IP，避開雲端 WAF）：
     python3 tw_intraday_twap_monitor.py --codes 3653,2330,2454,3661,3491 --poll-minutes 5 --rounds 12

  3. 離線自我測試（驗證 trade.z 優先、mktRT 剔除 090000、TWAP 乖離計算與雙軌表格）：
     python3 tw_intraday_twap_monitor.py --self-test
"""

import argparse
import datetime
import json
import os
import re
import shutil
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request

USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
)
MIS_BATCH_SIZE = 25
ORDINARY_STOCK_RE = re.compile(r"^[1-9]\d{3}$")


def parse_float(val):
    if val is None:
        return None
    s = str(val).strip().replace(",", "").replace("+", "")
    if not s or s in ("-", "--", "N/A", "null", "None"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def parse_int(val):
    f = parse_float(val)
    return int(round(f)) if f is not None else 0


def _curl_request(url, method="GET", payload=None, timeout=15):
    curl_bin = shutil.which("curl")
    if not curl_bin:
        raise RuntimeError("系統未安裝 curl")
    cmd = [
        curl_bin,
        "-sSL",
        "--max-time",
        str(timeout),
        "-H",
        f"User-Agent: {USER_AGENT}",
        "-H",
        "Accept: application/json, text/plain, */*",
    ]
    if method.upper() == "POST":
        cmd.extend(["-X", "POST", "--post302", "-H", "Content-Type: application/json"])
        if payload is not None:
            cmd.extend(["-d", json.dumps(payload, ensure_ascii=False)])
    cmd.append(url)
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout + 5)
    if proc.returncode != 0 or not proc.stdout.strip():
        raise RuntimeError(f"curl 失敗 (rc={proc.returncode}): {proc.stderr.strip()[:160]}")
    return json.loads(proc.stdout)


def http_json(url, method="GET", payload=None, timeout=15):
    """urllib + 302 re-POST 支援 + curl 回退"""
    ctx = ssl.create_default_context()
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json, */*"}
    data_bytes = None
    if method.upper() == "POST":
        headers["Content-Type"] = "application/json"
        data_bytes = json.dumps(payload or {}, ensure_ascii=False).encode("utf-8")

    class _PreservePostRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, hdrs, newurl):
            if code in (301, 302, 303, 307, 308) and req.get_method() == "POST":
                return urllib.request.Request(
                    newurl, data=req.data, headers=dict(req.header_items()), method="POST"
                )
            return super().redirect_request(req, fp, code, msg, hdrs, newurl)

    opener = urllib.request.build_opener(
        urllib.request.HTTPSHandler(context=ctx), _PreservePostRedirect()
    )
    req = urllib.request.Request(url, data=data_bytes, headers=headers, method=method.upper())
    try:
        with opener.open(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8", errors="replace"))
    except Exception as exc:
        try:
            return _curl_request(url, method=method, payload=payload, timeout=timeout)
        except Exception as curl_exc:
            raise RuntimeError(f"urllib={exc} | curl={curl_exc}") from exc


def extract_mis_price(item):
    """
    TWSE MIS 關鍵避坑：
    頂層 z 欄位常回傳 "-"，必須優先讀取巢狀 trade.z，再回退 z -> 買賣五檔中價 -> 昨收 y。
    """
    trade = item.get("trade") if isinstance(item.get("trade"), dict) else {}
    for candidate in (trade.get("z"), item.get("z")):
        p = parse_float(candidate)
        if p and p > 0:
            return p, "成交價"
    b_list = str(item.get("b", "")).split("_")
    a_list = str(item.get("a", "")).split("_")
    bp = parse_float(b_list[0]) if b_list else None
    ap = parse_float(a_list[0]) if a_list else None
    if bp and ap:
        return round((bp + ap) / 2.0, 2), "委買賣中價"
    if bp or ap:
        return bp or ap, "試撮價"
    return parse_float(item.get("y")), "昨收"


def fetch_mis_quotes(symbols_with_prefix):
    """
    查詢 TWSE/TPEx MIS 即時報價，強制分批（每批 <= 25 檔）。
    symbols_with_prefix 例：['tse_t00.tw', 'otc_o00.tw', 'tse_2330.tw', 'otc_3491.tw']
    """
    results = {}
    for i in range(0, len(symbols_with_prefix), MIS_BATCH_SIZE):
        batch = symbols_with_prefix[i : i + MIS_BATCH_SIZE]
        ex_ch = "|".join(batch)
        ts_ms = int(time.time() * 1000)
        url = f"https://mis.twse.com.tw/stock/api/getStockInfo.jsp?ex_ch={ex_ch}&json=1&delay=0&_={ts_ms}"
        data = http_json(url, method="GET", timeout=12)
        for item in data.get("msgArray", []):
            code = str(item.get("c", "")).strip()
            if not code:
                continue
            price, price_src = extract_mis_price(item)
            prev_close = parse_float(item.get("y"))
            chg_pct = ((price - prev_close) / prev_close * 100.0) if (price and prev_close) else 0.0
            results[code] = {
                "code": code,
                "name": str(item.get("n", code)).strip(),
                "ex": str(item.get("ex", "")).strip(),
                "price": price,
                "price_src": price_src,
                "prev_close": prev_close,
                "open": parse_float(item.get("o")),
                "high": parse_float(item.get("h")),
                "low": parse_float(item.get("l")),
                "limit_up": parse_float(item.get("u")),
                "limit_down": parse_float(item.get("w")),
                "volume_lots": parse_int(item.get("v")),
                "chg_pct": round(chg_pct, 2),
                "time": str(item.get("t", "")).strip(),
            }
        if i + MIS_BATCH_SIZE < len(symbols_with_prefix):
            time.sleep(0.4)
    return results


def parse_tpex_mktrt_twap(raw_bars):
    """
    解析 TPEx /api/mktRT 1 分鐘棒計算盤中均價線 (TWAP)：
    - 嚴格剔除 t=090000 昨收占位棒
    - 正確保留 t=999999 收盤棒
    - 若單棒含成交量 v > 0，同時計算成交量加權均價 (VWAP) 與時間均價 (TWAP)
    """
    valid_prices = []
    vwap_num = 0.0
    vwap_den = 0.0
    for bar in raw_bars:
        t_str = str(bar.get("t") or bar.get("time") or "").replace(":", "").strip()
        if t_str == "090000":
            continue
        p = parse_float(bar.get("c") or bar.get("p") or bar.get("close") or bar.get("price"))
        if p is None or p <= 0:
            continue
        valid_prices.append(p)
        v = parse_float(bar.get("v") or bar.get("vol") or bar.get("volume")) or 0.0
        if v > 0:
            vwap_num += p * v
            vwap_den += v
    if not valid_prices:
        return None
    twap = round(sum(valid_prices) / len(valid_prices), 2)
    vwap = round(vwap_num / vwap_den, 2) if vwap_den > 0 else twap
    return {"twap": twap, "vwap": vwap, "bars": len(valid_prices), "last": valid_prices[-1]}


def fetch_tpex_intraday_twap(code):
    """透過 TPEx mktRT 取得上櫃個股 1 分鐘盤中棒與均價線"""
    url = f"https://info.tpex.org.tw/api/mktRT?code={code}"
    data = http_json(url, method="GET", timeout=12)
    bars = data.get("data") if isinstance(data, dict) else (data if isinstance(data, list) else [])
    return parse_tpex_mktrt_twap(bars)


def fetch_taifex_near_futures(symbol_id="TXF", market_type="0"):
    """
    查詢 TAIFEX MIS 即時報價（POST + 302 re-POST + 僅抓第 1 頁 50 筆約 30 KB）。
    market_type: "0"=日盤, "1"=夜盤（個股期 SRF/QFF 17:25 開盤，開盤前 RtCode=2 屬正常）。
    """
    url = "https://mis.taifex.com.tw/futures/api/getQuoteList"
    payload = {
        "MarketType": str(market_type),
        "SymbolType": "F",
        "KindID": "1",
        "CID": symbol_id,
        "ExpireMonth": "",
        "RowSize": "50",
        "PageNo": "1",
        "SortColumn": "",
        "AscDesc": "A",
    }
    resp = http_json(url, method="POST", payload=payload, timeout=15)
    rt_code = str(resp.get("RtCode", ""))
    if rt_code == "2":
        return {"status": "NOT_OPEN", "message": f"{symbol_id} 尚未開盤 (RtCode=2)", "symbol": symbol_id}
    quotes = (resp.get("RtData") or {}).get("QuoteList", [])
    for q in quotes:
        sym = str(q.get("SymbolID") or "")
        if "/" in sym or not sym.startswith(symbol_id):
            continue
        last_p = parse_float(q.get("CLastPrice"))
        ref_p = parse_float(q.get("CRefPrice"))
        if last_p:
            diff = round(last_p - ref_p, 2) if ref_p else 0.0
            pct = round((diff / ref_p) * 100.0, 2) if ref_p else 0.0
            return {
                "status": "OK",
                "symbol": sym,
                "name": str(q.get("DispCName") or sym),
                "price": last_p,
                "ref_price": ref_p,
                "diff": diff,
                "chg_pct": pct,
                "volume": parse_int(q.get("CTotalVolume")),
            }
    return {"status": "EMPTY", "message": f"查無 {symbol_id} 有效近月報價", "symbol": symbol_id}


def classify_twap_status(price, prev_close, twap):
    """對齊截圖風格之江波狀態判定"""
    if price is None or twap is None or twap <= 0:
        return "待補均價", 0.0
    dev_pct = round((price - twap) / twap * 100.0, 2)
    is_up = (price > prev_close) if prev_close else (dev_pct >= 0)
    if is_up and price >= twap:
        return "均價之上+上漲", dev_pct
    if is_up and price < twap:
        return "⚠️ 上漲但破均價", dev_pct
    if (not is_up) and price >= twap:
        return "逆勢站回均價", dev_pct
    return "均價之下偏弱", dev_pct


def load_v51_signal_lookup(db_json_path="tw_full_market_db.json"):
    """唯讀載入本地 tw_full_market_db.json 與凍結版 screener_engine.py，計算 v5.1 燈號"""
    if not os.path.exists(db_json_path):
        return {}
    search_dirs = [os.getcwd(), os.path.dirname(os.path.abspath(__file__)), os.path.join(os.getcwd(), "tw_stock_ta_handover")]
    engine = None
    for d in search_dirs:
        if os.path.exists(os.path.join(d, "screener_engine.py")):
            if d not in sys.path:
                sys.path.insert(0, d)
            try:
                import screener_engine as engine  # type: ignore
                break
            except Exception:
                pass
    if engine is None:
        return {}

    with open(db_json_path, "r", encoding="utf-8") as f:
        db = json.load(f)
    taiex_map = db.get("taiex", {})
    out = {}
    for _, stock in (db.get("stocks") or {}).items():
        short = str(stock.get("short", ""))
        code = short.split()[0] if short else ""
        ohlcv = stock.get("ohlcv", [])
        if not code or len(ohlcv) < 25:
            continue
        bars = [
            {"date": r[0], "open": r[1], "high": r[2], "low": r[3], "close": r[4], "volume": r[5]}
            for r in ohlcv
        ]
        tx_series = []
        last_tx = None
        for b in bars:
            tx = taiex_map.get(b["date"])
            if tx and tx > 0:
                last_tx = tx
            tx_series.append(last_tx or 0.0)
        if not any(tx_series):
            continue
        highs = [float(b["high"]) for b in bars]
        lows = [float(b["low"]) for b in bars]
        closes = [float(b["close"]) for b in bars]
        try:
            res = engine.evaluate_stock(highs, lows, closes, tx_series)
            out[code] = res
        except Exception:
            continue
    return out


def render_markdown_table(rows):
    headers = [
        "市場", "代號／名稱", "即時價與漲跌幅", "盤中均價線",
        "對均價乖離", "成交量（張）", "江波狀態", "v5.1 燈號與關鍵價"
    ]
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    for r in rows:
        lines.append(
            f"| {r['market']} | **{r['code']} {r['name']}** | "
            f"{r['price']:,.2f} ({r['chg_pct']:+.2f}%) | "
            f"{r['twap']:,.2f} | {r['dev_pct']:+.2f}% | "
            f"{r['volume_lots']:,} | {r['twap_status']} | {r['v51_summary']} |"
        )
    return "\n".join(lines)


def run_self_test():
    """離線自我測試：驗證 trade.z 優先、mktRT 剔除 090000、江波乖離判定與雙軌表格輸出"""
    mock_mis = {"c": "2330", "n": "台積電", "z": "-", "trade": {"z": "1050.00"}, "y": "1035.00"}
    p, src = extract_mis_price(mock_mis)
    assert p == 1050.0 and src == "成交價", f"trade.z 解析錯誤: {p}, {src}"

    mock_bars = [
        {"t": "090000", "c": "100.0", "v": "0"},
        {"t": "090500", "c": "104.0", "v": "10"},
        {"t": "091000", "c": "106.0", "v": "30"},
        {"t": "999999", "c": "108.0", "v": "10"},
    ]
    twap_info = parse_tpex_mktrt_twap(mock_bars)
    assert twap_info["bars"] == 3 and twap_info["twap"] == 106.0, f"mktRT TWAP 錯誤: {twap_info}"

    s1, d1 = classify_twap_status(4185.0, 4050.0, 4154.09)
    s2, d2 = classify_twap_status(302.0, 283.0, 307.17)
    assert s1 == "均價之上+上漲" and d1 == 0.74
    assert s2 == "⚠️ 上漲但破均價" and d2 == -1.68

    sample_table = render_markdown_table([
        {
            "market": "上市", "code": "3653", "name": "健策",
            "price": 4185.0, "chg_pct": 3.33, "twap": 4154.09, "dev_pct": d1,
            "volume_lots": 1195, "twap_status": s1, "v51_summary": "LONG / 進場對齊",
        },
        {
            "market": "上市", "code": "7765", "name": "中華資安",
            "price": 302.0, "chg_pct": 6.71, "twap": 307.17, "dev_pct": d2,
            "volume_lots": 3676, "twap_status": s2, "v51_summary": "WATCH / 需站回均價",
        },
    ])
    assert "3653 健策" in sample_table and "上漲但破均價" in sample_table

    # 4. 驗證 load_v51_signal_lookup（構造 26 根日 K 假資料，確保 4 參數呼叫成功且查表非空）
    import tempfile
    dates_26 = [f"2026-10-{d:02d}" for d in range(1, 27)]
    mock_ohlcv = [
        [dt, 100.0 + i * 0.5, 102.0 + i * 0.5, 99.0 + i * 0.5, 101.0 + i * 0.5, 1000000]
        for i, dt in enumerate(dates_26)
    ]
    mock_taiex = {dt: 23000.0 - i * 10.0 for i, dt in enumerate(dates_26)}
    mock_db = {
        "taiex": mock_taiex,
        "stocks": {"REAL_9999": {"short": "9999 測試股", "market": "上市", "ohlcv": mock_ohlcv}},
    }
    with tempfile.NamedTemporaryFile("w", suffix=".json", encoding="utf-8", delete=False) as tf:
        json.dump(mock_db, tf, ensure_ascii=False)
        tmp_db_path = tf.name
    try:
        v51_lookup = load_v51_signal_lookup(tmp_db_path)
        assert "9999" in v51_lookup, f"load_v51_signal_lookup 回傳為空: {v51_lookup}"
        assert v51_lookup["9999"]["action"] in ("LONG", "WATCH", "WAIT")
        assert v51_lookup["9999"]["entry"] > 0 and v51_lookup["9999"]["rr"] > 0
    finally:
        if os.path.exists(tmp_db_path):
            os.remove(tmp_db_path)

    print("✅ tw_intraday_twap_monitor.py 離線自我測試全數通過（trade.z 優先 / mktRT 090000 剔除 / 江波雙軌判定 / v5.1 25+日K查表非空）。")
    print("\n" + sample_table)


def main():
    parser = argparse.ArgumentParser(description="台股盤中江波圖 (TWAP) × 期貨 × v5.1 雙軌監控腳本")
    parser.add_argument("--codes", type=str, default="2330,2454,3661,3491", help="監控代號（逗號分隔）")
    parser.add_argument("--otc-codes", type=str, default="", help="明確指定為上櫃之代號（其餘預設上市，若於 db.json 已有市場別則自動辨識）")
    parser.add_argument("--db-json", type=str, default="tw_full_market_db.json", help="本地全市場 JSON 路徑")
    parser.add_argument("--futures", action="store_true", help="同時查詢台指期近月 (TXF) 即時報價")
    parser.add_argument("--night", action="store_true", help="查詢夜盤期貨 (MarketType=1)")
    parser.add_argument("--poll-minutes", type=float, default=0.0, help="輪詢間隔分鐘（0 表示單次執行）")
    parser.add_argument("--rounds", type=int, default=1, help="輪詢次數（累計上市 TWAP 用）")
    parser.add_argument("--self-test", action="store_true", help="執行離線自我測試")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return

    otc_set = {c.strip() for c in args.otc_codes.split(",") if c.strip()}
    market_lookup = {}
    if os.path.exists(args.db_json):
        with open(args.db_json, "r", encoding="utf-8") as f:
            db = json.load(f)
        for st in (db.get("stocks") or {}).values():
            c = str(st.get("short", "")).split()[0]
            if c:
                market_lookup[c] = st.get("market", "上市")

    codes = [c.strip() for c in args.codes.split(",") if ORDINARY_STOCK_RE.match(c.strip())]
    v51_map = load_v51_signal_lookup(args.db_json)

    mis_symbols = ["tse_t00.tw", "otc_o00.tw"]
    for c in codes:
        is_otc = (c in otc_set) or (market_lookup.get(c) == "上櫃")
        mis_symbols.append(f"{'otc' if is_otc else 'tse'}_{c}.tw")

    price_history = {c: [] for c in codes}
    for rd in range(max(1, args.rounds)):
        now_str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        quotes = fetch_mis_quotes(mis_symbols)
        print(f"\n=== 台股盤中江波 × v5.1 雙軌監控（{now_str}，第 {rd+1}/{args.rounds} 輪）===")
        for idx_code, label in (("t00", "加權指數 TAIEX"), ("o00", "櫃買指數 OTC")):
            if idx_code in quotes and quotes[idx_code]["price"]:
                q = quotes[idx_code]
                print(f"- {label}：{q['price']:,.2f} ({q['chg_pct']:+.2f}%)")

        if args.futures:
            fut = fetch_taifex_near_futures("TXF", market_type="1" if args.night else "0")
            if fut.get("status") == "OK":
                print(f"- 台指期近月 ({fut['symbol']})：{fut['price']:,.0f} ({fut['diff']:+.0f} / {fut['chg_pct']:+.2f}%) 成交量 {fut['volume']:,}")
            else:
                print(f"- 台指期狀態：{fut.get('message')}")

        rows = []
        for c in codes:
            q = quotes.get(c)
            if not q or not q["price"]:
                continue
            price_history[c].append(q["price"])
            is_otc = q["ex"] == "otc"
            twap_val = None
            if is_otc:
                try:
                    info = fetch_tpex_intraday_twap(c)
                    if info:
                        twap_val = info["twap"]
                except Exception:
                    twap_val = None
            if twap_val is None:
                if len(price_history[c]) >= 2:
                    twap_val = round(sum(price_history[c]) / len(price_history[c]), 2)
                else:
                    pts = [x for x in (q["open"], q["high"], q["low"], q["price"]) if x]
                    twap_val = round(sum(pts) / len(pts), 2) if pts else q["price"]

            twap_status, dev_pct = classify_twap_status(q["price"], q["prev_close"], twap_val)
            v51 = v51_map.get(c)
            if v51:
                v51_summary = f"{v51.get('action', 'N/A')} ({v51.get('entry', '-')}/{v51.get('sl', '-')}/{v51.get('tp', '-')})"
            else:
                v51_summary = "未在本地日K庫"
            rows.append({
                "market": "上櫃" if is_otc else "上市",
                "code": c,
                "name": q["name"],
                "price": q["price"],
                "chg_pct": q["chg_pct"],
                "twap": twap_val,
                "dev_pct": dev_pct,
                "volume_lots": q["volume_lots"],
                "twap_status": twap_status,
                "v51_summary": v51_summary,
            })
        print(render_markdown_table(rows))
        if args.poll_minutes > 0 and rd + 1 < args.rounds:
            time.sleep(args.poll_minutes * 60)


if __name__ == "__main__":
    main()
