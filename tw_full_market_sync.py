#!/usr/bin/env python3
"""
台股全市場（上市 TWSE + 上櫃 TPEx）每日行情與籌碼同步伺服器 v5.2
==================================================================
- 零第三方套件相依（僅使用 Python 3 內建標準函式庫；內建 urllib + curl 雙軌回退）
- 嚴格保留 4 碼上市／上櫃普通股（^[1-9]\d{3}$），排除 00xx ETF、02xx ETN、權證與特別股
- 完全相容 v5.1 SQLite / JSON / 16 欄 CSV 結構，不改動凍結之 screener_engine.py
- v5.2 端點升級：
  1. fetch_json 新增 urllib -> curl 雙軌回退與重試機制
  2. TPEx 日收盤優先接上官方 OpenAPI `tpex_mainboard_daily_close_quotes`（失敗自動回退 `tpex_mainboard_quotes`）
  3. TPEx 三大法人優先接上官方 OpenAPI `3insti`（失敗自動回退 `3itrade_hedge_result.php`）
  4. 新增盤後信用與借券籌碼同步（--skip-chips 可略過）：
     - TWSE 融資融券：rwd/zh/marginTrading/MI_MARGN（區分 券資比 = 融券÷融資）
     - TWSE 借券賣出餘額：rwd/zh/marginTrading/TWT93U 欄位 [12]（嚴格剔除空白代號「合計」列避免翻倍）
     - TWSE 大盤融資維持率：rwd/zh/marginTrading/BFIJ3U（keepRate）
     - TPEx 融資融券與借券賣出：openapi/v1/margin_bal_result + tpex_margin_sbl

使用方式：
  1. 首次建置（以真實 OHLC 基線 CSV 匯入，再同步今日全市場）：
     python3 tw_full_market_sync_v52.py --seed-csv tw_stocks_database_43_20261125.csv

  2. 每日盤後同步（行情＋法人＋信用借券）並啟動本機看盤：
     python3 tw_full_market_sync_v52.py --serve

  3. 離線語法與解析邏輯自我測試（不需連網）：
     python3 tw_full_market_sync_v52.py --self-test
"""

import argparse
import csv
import datetime
import functools
import http.server
import io
import json
import os
import random
import re
import shutil
import socketserver
import sqlite3
import ssl
import subprocess
import time
import urllib.error
import urllib.request

DB_PATH = "tw_full_market.db"
OUT_JSON = "tw_full_market_db.json"
OUT_CSV = "tw_full_market_db.csv"
USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
)

ORDINARY_STOCK_RE = re.compile(r"^[1-9]\d{3}$")


def parse_float(val):
    if val is None:
        return None
    s = str(val).strip().replace(",", "").replace("+", "").replace("%", "")
    if not s or s in ("--", "-", "N/A", "X0.00", "除權", "除息", "null", "None"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def parse_int(val):
    f = parse_float(val)
    return int(round(f)) if f is not None else 0


def roc_to_iso(roc_str):
    """將民國日期 (115/11/25、1151125) 或西元 YYYYMMDD 轉為 YYYY-MM-DD"""
    s = str(roc_str or "").strip()
    if re.match(r"^\d{4}-\d{2}-\d{2}$", s):
        return s
    if re.match(r"^\d{8}$", s):
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    m = re.match(r"^(\d{2,3})[/\-](\d{1,2})[/\-](\d{1,2})$", s)
    if m:
        y = int(m.group(1)) + 1911
        return f"{y:04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"
    m2 = re.match(r"^(\d{3})(\d{2})(\d{2})$", s)
    if m2:
        y = int(m2.group(1)) + 1911
        return f"{y:04d}-{int(m2.group(2)):02d}-{int(m2.group(3)):02d}"
    return datetime.date.today().isoformat()


def _fetch_via_curl(url, timeout=20):
    curl_bin = shutil.which("curl")
    if not curl_bin:
        raise RuntimeError("系統未安裝 curl，無法執行 curl 回退")
    cmd = [
        curl_bin,
        "-sSL",
        "--max-time",
        str(timeout),
        "-H",
        f"User-Agent: {USER_AGENT}",
        "-H",
        "Accept: application/json, text/plain, */*",
        url,
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout + 5)
    if proc.returncode != 0 or not proc.stdout.strip():
        raise RuntimeError(f"curl 失敗 (rc={proc.returncode}): {proc.stderr.strip()[:160]}")
    return json.loads(proc.stdout)


def fetch_json(url, timeout=20, retries=2):
    """優先使用 urllib，失敗時自動改走 curl 回退，並搭配退避重試"""
    ctx = ssl.create_default_context()
    req = urllib.request.Request(
        url, headers={"User-Agent": USER_AGENT, "Accept": "application/json, */*"}
    )
    last_exc = None
    for attempt in range(retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                return json.loads(raw)
        except Exception as exc:
            last_exc = exc
            try:
                return _fetch_via_curl(url, timeout=timeout)
            except Exception as curl_exc:
                last_exc = RuntimeError(f"urllib={exc} | curl={curl_exc}")
            if attempt < retries:
                wait = 2.5 + random.uniform(0.8, 2.2)
                print(f"  [重試 {attempt+1}/{retries}] {url} 失敗 ({last_exc})，等待 {wait:.1f}s...")
                time.sleep(wait)
    raise last_exc


def _fetch_text_via_curl(url, timeout=20):
    curl_bin = shutil.which("curl")
    if not curl_bin:
        raise RuntimeError("系統未安裝 curl，無法執行 curl 回退")
    cmd = [
        curl_bin,
        "-sSL",
        "--max-time",
        str(timeout),
        "-H",
        f"User-Agent: {USER_AGENT}",
        "-H",
        "Accept: application/json, text/plain, */*",
        url,
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout + 5)
    if proc.returncode != 0 or not proc.stdout.strip():
        raise RuntimeError(f"curl 失敗 (rc={proc.returncode}): {proc.stderr.strip()[:160]}")
    return proc.stdout


def fetch_text(url, timeout=20, retries=2):
    """與 fetch_json 相同的 urllib→curl 雙軌回退，但回傳原始文字（供 CSV 解析）"""
    ctx = ssl.create_default_context()
    req = urllib.request.Request(
        url, headers={"User-Agent": USER_AGENT, "Accept": "application/json, */*"}
    )
    last_exc = None
    for attempt in range(retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
                return resp.read().decode("utf-8", errors="replace").lstrip("\ufeff")
        except Exception as exc:
            last_exc = exc
            try:
                return _fetch_text_via_curl(url, timeout=timeout).lstrip("\ufeff")
            except Exception as curl_exc:
                last_exc = RuntimeError(f"urllib={exc} | curl={curl_exc}")
            if attempt < retries:
                wait = 2.5 + random.uniform(0.8, 2.2)
                print(f"  [重試 {attempt+1}/{retries}] {url} 失敗 ({last_exc})，等待 {wait:.1f}s...")
                time.sleep(wait)
    raise last_exc


def init_db(conn):
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS stocks (
            code TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            market TEXT NOT NULL,
            sector TEXT DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS daily_bars (
            code TEXT NOT NULL,
            date TEXT NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            volume INTEGER NOT NULL,
            PRIMARY KEY (code, date)
        );
        CREATE TABLE IF NOT EXISTS taiex_bars (
            date TEXT PRIMARY KEY,
            close REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS inst_flows (
            code TEXT NOT NULL,
            date TEXT NOT NULL,
            foreign_net INTEGER DEFAULT 0,
            trust_net INTEGER DEFAULT 0,
            dealer_net INTEGER DEFAULT 0,
            total_net INTEGER DEFAULT 0,
            PRIMARY KEY (code, date)
        );
        CREATE TABLE IF NOT EXISTS margin_sbl (
            code TEXT NOT NULL,
            date TEXT NOT NULL,
            margin_bal INTEGER DEFAULT 0,
            short_bal INTEGER DEFAULT 0,
            sbl_short_bal INTEGER DEFAULT 0,
            short_margin_ratio REAL DEFAULT 0.0,
            PRIMARY KEY (code, date)
        );
        CREATE TABLE IF NOT EXISTS market_chips (
            date TEXT NOT NULL,
            market TEXT NOT NULL,
            keep_rate REAL,
            margin_total_lots INTEGER DEFAULT 0,
            short_total_lots INTEGER DEFAULT 0,
            sbl_total_lots INTEGER DEFAULT 0,
            PRIMARY KEY (date, market)
        );
        CREATE INDEX IF NOT EXISTS idx_daily_code_date ON daily_bars(code, date);
        CREATE INDEX IF NOT EXISTS idx_inst_code_date ON inst_flows(code, date);
        CREATE INDEX IF NOT EXISTS idx_margin_code_date ON margin_sbl(code, date);
        """
    )
    conn.commit()


def seed_from_csv(conn, csv_path):
    """將真實 OHLC 基線 CSV（如 tw_stocks_database_43_20261125.csv）匯入 SQLite"""
    if not os.path.exists(csv_path):
        print(f"[警告] 找不到基線 CSV：{csv_path}，略過匯入。")
        return 0
    inserted_bars = 0
    inserted_taiex = 0
    with open(csv_path, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for r in reader:
            code = str(r.get("code", "")).strip()
            if not ORDINARY_STOCK_RE.match(code):
                continue
            name = str(r.get("name", "")).strip() or code
            market = str(r.get("market", "上市")).strip() or "上市"
            sector = str(r.get("sector", "")).strip()
            dt = str(r.get("date", "")).strip()
            c = parse_float(r.get("close"))
            if not dt or c is None or c <= 0:
                continue
            o = parse_float(r.get("open")) or c
            h = parse_float(r.get("high")) or max(o, c)
            l = parse_float(r.get("low")) or min(o, c)
            vol = parse_int(r.get("volume_shares"))
            conn.execute(
                "INSERT OR IGNORE INTO stocks(code, name, market, sector) VALUES (?, ?, ?, ?)",
                (code, name, market, sector),
            )
            cur = conn.execute(
                "INSERT OR IGNORE INTO daily_bars(code, date, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (code, dt, o, h, l, c, vol),
            )
            if cur.rowcount > 0:
                inserted_bars += 1
            tx = parse_float(r.get("taiex_close"))
            if tx and tx > 0:
                tcur = conn.execute(
                    "INSERT OR IGNORE INTO taiex_bars(date, close) VALUES (?, ?)",
                    (dt, tx),
                )
                if tcur.rowcount > 0:
                    inserted_taiex += 1
    conn.commit()
    print(f"[基線匯入] 自 {csv_path} 匯入 {inserted_bars} 筆日 K、{inserted_taiex} 筆加權指數。")
    return inserted_bars


def sync_taiex(conn):
    """抓取加權指數當月與前兩個月收盤，供 S02 RS 計算基準"""
    today = datetime.date.today()
    months = []
    y, m = today.year, today.month
    for _ in range(3):
        months.append(f"{y:04d}{m:02d}01")
        m -= 1
        if m == 0:
            m = 12
            y -= 1

    inserted = 0
    for ymd in reversed(months):
        url = f"https://www.twse.com.tw/rwd/zh/TAIEX/MI_5MINS_HIST?response=json&date={ymd}"
        try:
            data = fetch_json(url)
            if data.get("stat") != "OK":
                continue
            for row in data.get("data", []):
                dt = roc_to_iso(row[0])
                close = parse_float(row[4])
                if close:
                    conn.execute(
                        "INSERT OR REPLACE INTO taiex_bars(date, close) VALUES (?, ?)",
                        (dt, close),
                    )
                    inserted += 1
            time.sleep(random.uniform(1.0, 1.8))
        except Exception as exc:
            print(f"[警告] 加權指數 {ymd} 抓取失敗: {exc}")
    conn.commit()
    print(f"[TAIEX] 已同步 {inserted} 筆加權指數日收盤。")


def sync_twse_daily(conn):
    """抓取 TWSE 上市全市場當日收盤行情"""
    url = "https://www.twse.com.tw/rwd/zh/afterTrading/STOCK_DAY_ALL?response=json"
    print("[TWSE] 正在抓取上市全市場日行情...")
    raw = fetch_text(url)
    rows = []
    trade_date = ""
    if raw.lstrip().startswith("{"):
        # 舊格式：JSON（若證交所恢復回傳 JSON）
        data = json.loads(raw)
        trade_date = roc_to_iso(data.get("date", ""))
        rows = data.get("data", [])
    else:
        # 新格式：CSV（2026-11-27 起證交所改回傳 text/csv）
        # 欄位：日期,證券代號,證券名稱,成交股數,成交金額,開盤價,最高價,最低價,收盤價,漲跌價差,成交筆數
        for r in csv.reader(io.StringIO(raw)):
            if len(r) < 11 or r[0].strip() == "日期":
                continue
            if not trade_date:
                trade_date = roc_to_iso(r[0])
            # 轉成與舊 JSON 相同的 10 欄位順序：[0]代號 [1]名稱 [2]成交股數 [3]成交金額 [4]開盤 [5]最高 [6]最低 [7]收盤 [8]漲跌價差 [9]成交筆數
            rows.append(r[1:11])
    if not trade_date:
        trade_date = datetime.date.today().isoformat()
    count = 0
    for r in rows:
        code = str(r[0]).strip()
        if not ORDINARY_STOCK_RE.match(code):
            continue
        name = str(r[1]).strip()
        vol = parse_int(r[2])
        o, h, l, c = parse_float(r[4]), parse_float(r[5]), parse_float(r[6]), parse_float(r[7])
        if c is None or c <= 0:
            continue
        o = o if o and o > 0 else c
        h = h if h and h > 0 else max(o, c)
        l = l if l and l > 0 else min(o, c)
        conn.execute(
            "INSERT OR REPLACE INTO stocks(code, name, market, sector) VALUES (?, ?, '上市', COALESCE((SELECT sector FROM stocks WHERE code=?), '上市普通股'))",
            (code, name, code),
        )
        conn.execute(
            "INSERT OR REPLACE INTO daily_bars(code, date, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (code, trade_date, o, h, l, c, vol),
        )
        count += 1
    conn.commit()
    print(f"[TWSE] 已寫入 {trade_date} 共 {count} 檔上市普通股。")
    return trade_date


def sync_tpex_daily(conn):
    """抓取 TPEx 上櫃全市場當日收盤行情（優先新版 OpenAPI，失敗自動回退舊端點）"""
    endpoints = [
        "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes",
        "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_quotes",
    ]
    print("[TPEx] 正在抓取上櫃全市場日行情...")
    data = None
    used_url = ""
    for url in endpoints:
        try:
            resp = fetch_json(url)
            if isinstance(resp, list) and len(resp) > 0:
                data = resp
                used_url = url
                break
        except Exception as exc:
            print(f"  [TPEx 端點切換] {url} 失敗 ({exc})")
    if not data:
        print("[警告] TPEx 上櫃日行情端點皆無有效清單，略過。")
        return ""

    count = 0
    latest_date = ""
    for item in data:
        code = str(item.get("SecuritiesCompanyCode") or item.get("Code") or "").strip()
        if not ORDINARY_STOCK_RE.match(code):
            continue
        name = str(item.get("CompanyName") or item.get("Name") or code).strip()
        trade_date = roc_to_iso(item.get("Date", ""))
        latest_date = trade_date
        c = parse_float(item.get("Close"))
        if c is None or c <= 0:
            continue
        o = parse_float(item.get("Open")) or c
        h = parse_float(item.get("High")) or max(o, c)
        l = parse_float(item.get("Low")) or min(o, c)
        vol = parse_int(item.get("TradingShares") or item.get("TradeVolume"))
        conn.execute(
            "INSERT OR REPLACE INTO stocks(code, name, market, sector) VALUES (?, ?, '上櫃', COALESCE((SELECT sector FROM stocks WHERE code=?), '上櫃普通股'))",
            (code, name, code),
        )
        conn.execute(
            "INSERT OR REPLACE INTO daily_bars(code, date, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (code, trade_date, o, h, l, c, vol),
        )
        count += 1
    conn.commit()
    print(f"[TPEx] 已寫入 {latest_date} 共 {count} 檔上櫃普通股（來源：{used_url.split('/')[-1]}）。")
    return latest_date


def sync_twse_inst(conn):
    """抓取 TWSE 上市全市場當日三大法人買賣超（單位換算為張）"""
    url = "https://www.twse.com.tw/rwd/zh/fund/T86?response=json&selectType=ALLBUT0999"
    print("[TWSE 籌碼] 正在抓取上市三大法人買賣超...")
    try:
        data = fetch_json(url)
        if data.get("stat") != "OK":
            print("[警告] TWSE T86 非 OK 狀態（可能尚未公布），略過。")
            return
        trade_date = roc_to_iso(data.get("date", ""))
        count = 0
        for r in data.get("data", []):
            code = str(r[0]).strip()
            if not ORDINARY_STOCK_RE.match(code):
                continue
            f_lots = round(parse_int(r[4]) / 1000.0) if len(r) > 4 else 0
            t_lots = round(parse_int(r[10]) / 1000.0) if len(r) > 10 else 0
            d_lots = round(parse_int(r[11]) / 1000.0) if len(r) > 11 else 0
            tot_lots = round(parse_int(r[18]) / 1000.0) if len(r) > 18 else (f_lots + t_lots + d_lots)
            conn.execute(
                "INSERT OR REPLACE INTO inst_flows(code, date, foreign_net, trust_net, dealer_net, total_net) VALUES (?, ?, ?, ?, ?, ?)",
                (code, trade_date, f_lots, t_lots, d_lots, tot_lots),
            )
            count += 1
        conn.commit()
        print(f"[TWSE 籌碼] 已寫入 {trade_date} 共 {count} 檔上市三大法人買賣超。")
    except Exception as exc:
        print(f"[警告] TWSE 三大法人抓取失敗: {exc}")


def _first_present(mapping, keys, default=0):
    for k in keys:
        if k in mapping and mapping[k] is not None and str(mapping[k]).strip() != "":
            return mapping[k]
    return default


def _parse_tpex_3insti_openapi(items):
    """解析 TPEx OpenAPI /v1/tpex_3insti_daily_trading 回傳清單 -> [(code, date, f_lots, t_lots, d_lots, tot_lots)]"""
    out = []
    for it in items:
        code = str(it.get("SecuritiesCompanyCode") or it.get("Code") or "").strip()
        if not ORDINARY_STOCK_RE.match(code):
            continue
        dt = roc_to_iso(it.get("Date", ""))
        f_sh = parse_int(_first_present(it, (
            "ForeignInvestorsIncludeMainlandAreaInvestors-Difference",
            "Foreign Investors include Mainland Area Investors (Foreign Dealers excluded)-Difference",
        ), 0))
        t_sh = parse_int(_first_present(it, ("SecuritiesInvestmentTrustCompanies-Difference",), 0))
        d_sh = parse_int(_first_present(it, ("Dealers-Difference",), 0))
        tot_sh = parse_int(_first_present(it, ("TotalDifference",), f_sh + t_sh + d_sh))
        out.append((code, dt, round(f_sh / 1000.0), round(t_sh / 1000.0), round(d_sh / 1000.0), round(tot_sh / 1000.0)))
    return out


def sync_tpex_inst(conn):
    """抓取 TPEx 上櫃全市場當日三大法人買賣超（優先 OpenAPI tpex_3insti_daily_trading，失敗回退 legacy PHP）"""
    print("[TPEx 籌碼] 正在抓取上櫃三大法人買賣超...")
    try:
        openapi_data = fetch_json("https://www.tpex.org.tw/openapi/v1/tpex_3insti_daily_trading")
        if isinstance(openapi_data, list) and openapi_data:
            parsed = _parse_tpex_3insti_openapi(openapi_data)
            if parsed:
                for row in parsed:
                    conn.execute(
                        "INSERT OR REPLACE INTO inst_flows(code, date, foreign_net, trust_net, dealer_net, total_net) VALUES (?, ?, ?, ?, ?, ?)",
                        row,
                    )
                conn.commit()
                print(f"[TPEx 籌碼] 已寫入 {parsed[0][1]} 共 {len(parsed)} 檔上櫃三大法人（來源：OpenAPI tpex_3insti_daily_trading）。")
                return
    except Exception as exc:
        print(f"  [TPEx 籌碼切換] OpenAPI tpex_3insti_daily_trading 失敗 ({exc})，嘗試 legacy 端點...")

    try:
        url = "https://www.tpex.org.tw/web/stock/3insti/daily_trade/3itrade_hedge_result.php?l=zh-tw&o=json&se=EW&t=D"
        data = fetch_json(url)
        tables = data.get("tables", [])
        rows = tables[0].get("data", []) if tables else data.get("aaData", [])
        raw_date = data.get("date", "") or data.get("reportDate", "")
        trade_date = roc_to_iso(raw_date) if raw_date else datetime.date.today().isoformat()
        count = 0
        for r in rows:
            code = str(r[0]).strip()
            if not ORDINARY_STOCK_RE.match(code):
                continue
            f_lots = round(parse_int(r[10]) / 1000.0) if len(r) > 10 else 0
            t_lots = round(parse_int(r[13]) / 1000.0) if len(r) > 13 else 0
            d_lots = round(parse_int(r[22]) / 1000.0) if len(r) > 22 else 0
            tot_lots = round(parse_int(r[23]) / 1000.0) if len(r) > 23 else (f_lots + t_lots + d_lots)
            conn.execute(
                "INSERT OR REPLACE INTO inst_flows(code, date, foreign_net, trust_net, dealer_net, total_net) VALUES (?, ?, ?, ?, ?, ?)",
                (code, trade_date, f_lots, t_lots, d_lots, tot_lots),
            )
            count += 1
        conn.commit()
        print(f"[TPEx 籌碼] 已寫入 {trade_date} 共 {count} 檔上櫃三大法人（來源：legacy）。")
    except Exception as exc:
        print(f"[警告] TPEx 三大法人抓取失敗: {exc}")


def parse_bfij3u_keep_rate(kdata):
    """解析 TWSE BFIJ3U 大盤融資維持率（實測回傳為單一物件，內含 keepRate，無 data 陣列）"""
    if not isinstance(kdata, dict):
        return None
    kr = parse_float(kdata.get("keepRate"))
    if kr is not None:
        return kr
    if kdata.get("stat") == "OK" and kdata.get("data"):
        last_row = kdata["data"][-1]
        return parse_float(last_row[-1])
    return None


def parse_twt93u_sbl(data):
    """
    解析 TWSE TWT93U 借券賣出餘額（欄位 [12] = 當日餘額，單位股 -> 換算張）。
    嚴格剔除空白代號之「合計」列，避免全市場加總翻倍；同時回傳官方合計以供核對。
    """
    per_stock = {}
    official_total_shares = None
    for row in data.get("data", []):
        if len(row) <= 12:
            continue
        code = str(row[0]).strip()
        name = str(row[1]).strip() if len(row) > 1 else ""
        bal_shares = parse_int(row[12])
        if not code or "合計" in name or "總計" in name:
            if "合計" in name or "總計" in name:
                official_total_shares = bal_shares
            continue
        if ORDINARY_STOCK_RE.match(code):
            per_stock[code] = round(bal_shares / 1000.0)
    return per_stock, (round(official_total_shares / 1000.0) if official_total_shares is not None else None)


def sync_twse_margin_sbl(conn, ymd_str=None):
    """抓取 TWSE 融資融券 (MI_MARGN)、借券賣出 (TWT93U[12])、大盤融資維持率 (BFIJ3U)"""
    ymd = ymd_str or datetime.date.today().strftime("%Y%m%d")
    trade_date = roc_to_iso(ymd)
    margin_map = {}
    market_margin_lots = 0
    market_short_lots = 0
    keep_rate = None

    print(f"[TWSE 信用/借券] 正在同步 {trade_date} MI_MARGN / TWT93U / BFIJ3U...")
    try:
        mdata = fetch_json(
            f"https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN?response=json&date={ymd}&selectType=ALL"
        )
        if mdata.get("stat") == "OK":
            trade_date = roc_to_iso(mdata.get("date", ymd))
            tables = mdata.get("tables", [])
            if len(tables) >= 1:
                for row in tables[0].get("data", []):
                    label = str(row[0]).strip()
                    if "融資(交易單位)" in label and len(row) > 5:
                        market_margin_lots = parse_int(row[5])
                    elif "融券(交易單位)" in label and len(row) > 5:
                        market_short_lots = parse_int(row[5])
            if len(tables) >= 2:
                for row in tables[1].get("data", []):
                    code = str(row[0]).strip()
                    if not ORDINARY_STOCK_RE.match(code) or len(row) <= 12:
                        continue
                    m_bal = parse_int(row[6])
                    s_bal = parse_int(row[12])
                    sm_ratio = round((s_bal / m_bal) * 100.0, 2) if m_bal > 0 else 0.0
                    margin_map[code] = (m_bal, s_bal, sm_ratio)
    except Exception as exc:
        print(f"  [警告] TWSE MI_MARGN 抓取失敗: {exc}")

    sbl_map = {}
    sbl_total_lots = 0
    try:
        sdata = fetch_json(
            f"https://www.twse.com.tw/rwd/zh/marginTrading/TWT93U?response=json&date={ymd}"
        )
        if sdata.get("stat") == "OK":
            sbl_map, official_tot = parse_twt93u_sbl(sdata)
            sbl_total_lots = official_tot if official_tot is not None else sum(sbl_map.values())
    except Exception as exc:
        print(f"  [警告] TWSE TWT93U 抓取失敗: {exc}")

    try:
        kdata = fetch_json(
            f"https://www.twse.com.tw/rwd/zh/marginTrading/BFIJ3U?response=json&date={ymd}"
        )
        keep_rate = parse_bfij3u_keep_rate(kdata)
    except Exception as exc:
        print(f"  [警告] TWSE BFIJ3U 抓取失敗: {exc}")

    all_codes = set(margin_map.keys()) | set(sbl_map.keys())
    for code in all_codes:
        m_bal, s_bal, sm_ratio = margin_map.get(code, (0, 0, 0.0))
        sbl_bal = sbl_map.get(code, 0)
        conn.execute(
            "INSERT OR REPLACE INTO margin_sbl(code, date, margin_bal, short_bal, sbl_short_bal, short_margin_ratio) VALUES (?, ?, ?, ?, ?, ?)",
            (code, trade_date, m_bal, s_bal, sbl_bal, sm_ratio),
        )
    if market_margin_lots or market_short_lots or sbl_total_lots or keep_rate is not None:
        conn.execute(
            "INSERT OR REPLACE INTO market_chips(date, market, keep_rate, margin_total_lots, short_total_lots, sbl_total_lots) VALUES (?, '上市', ?, ?, ?, ?)",
            (trade_date, keep_rate, market_margin_lots, market_short_lots, sbl_total_lots),
        )
    conn.commit()
    print(
        f"[TWSE 信用/借券] {trade_date} 寫入 {len(all_codes)} 檔"
        f"（大盤維持率={keep_rate if keep_rate is not None else 'N/A'}%、借券賣出合計={sbl_total_lots:,} 張）。"
    )


def sync_tpex_margin_sbl(conn):
    """抓取 TPEx 上櫃信用交易餘額 (tpex_mainboard_margin_balance) 與借券賣出餘額 (tpex_margin_sbl，僅最新交易日)"""
    print("[TPEx 信用/借券] 正在同步上櫃 tpex_mainboard_margin_balance / tpex_margin_sbl...")
    margin_map = {}
    sbl_map = {}
    trade_date = datetime.date.today().isoformat()

    try:
        m_items = fetch_json("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_margin_balance")
        if isinstance(m_items, list):
            for it in m_items:
                code = str(it.get("SecuritiesCompanyCode") or "").strip()
                if not ORDINARY_STOCK_RE.match(code):
                    continue
                if it.get("Date"):
                    trade_date = roc_to_iso(it["Date"])
                m_bal = parse_int(it.get("MarginPurchaseBalance") or 0)
                s_bal = parse_int(it.get("ShortSaleBalance") or 0)
                sm_ratio = round((s_bal / m_bal) * 100.0, 2) if m_bal > 0 else 0.0
                margin_map[code] = (m_bal, s_bal, sm_ratio)
    except Exception as exc:
        print(f"  [警告] TPEx tpex_mainboard_margin_balance 抓取失敗: {exc}")

    try:
        s_items = fetch_json("https://www.tpex.org.tw/openapi/v1/tpex_margin_sbl")
        if isinstance(s_items, list):
            for it in s_items:
                code = str(it.get("SecuritiesCompanyCode") or "").strip()
                if not ORDINARY_STOCK_RE.match(code):
                    continue
                if it.get("Date"):
                    trade_date = roc_to_iso(it["Date"])
                sbl_shares = parse_int(it.get("SecuritiesBorrowingBalanceOfTheMarketDay") or 0)
                sbl_map[code] = round(sbl_shares / 1000.0)
    except Exception as exc:
        print(f"  [警告] TPEx tpex_margin_sbl 抓取失敗: {exc}")

    all_codes = set(margin_map.keys()) | set(sbl_map.keys())
    for code in all_codes:
        m_bal, s_bal, sm_ratio = margin_map.get(code, (0, 0, 0.0))
        sbl_bal = sbl_map.get(code, 0)
        conn.execute(
            "INSERT OR REPLACE INTO margin_sbl(code, date, margin_bal, short_bal, sbl_short_bal, short_margin_ratio) VALUES (?, ?, ?, ?, ?, ?)",
            (code, trade_date, m_bal, s_bal, sbl_bal, sm_ratio),
        )
    if all_codes:
        conn.execute(
            "INSERT OR REPLACE INTO market_chips(date, market, keep_rate, margin_total_lots, short_total_lots, sbl_total_lots) VALUES (?, '上櫃', NULL, ?, ?, ?)",
            (
                trade_date,
                sum(v[0] for v in margin_map.values()),
                sum(v[1] for v in margin_map.values()),
                sum(sbl_map.values()),
            ),
        )
    conn.commit()
    print(f"[TPEx 信用/借券] {trade_date} 寫入 {len(all_codes)} 檔（借券賣出合計={sum(sbl_map.values()):,} 張）。")


def backfill_twse_stock(conn, code, months=3):
    today = datetime.date.today()
    y, m = today.year, today.month
    total = 0
    for _ in range(months):
        ymd = f"{y:04d}{m:02d}01"
        url = f"https://www.twse.com.tw/rwd/zh/afterTrading/STOCK_DAY?response=json&date={ymd}&stockNo={code}"
        try:
            data = fetch_json(url)
            if data.get("stat") == "OK":
                for row in data.get("data", []):
                    dt = roc_to_iso(row[0])
                    vol = parse_int(row[1])
                    o, h, l, c = parse_float(row[3]), parse_float(row[4]), parse_float(row[5]), parse_float(row[6])
                    if c and c > 0:
                        conn.execute(
                            "INSERT OR REPLACE INTO daily_bars(code, date, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?)",
                            (code, dt, o or c, h or c, l or c, c, vol),
                        )
                        total += 1
                conn.commit()
        except Exception as exc:
            print(f"  [上市回補略過] {code} {ymd}: {exc}")
        time.sleep(random.uniform(2.8, 4.2))
        m -= 1
        if m == 0:
            m = 12
            y -= 1
    print(f"  [回補完成] 上市 {code}：共 {total} 根日 K")
    return total


def backfill_tpex_stock(conn, code, months=3):
    today = datetime.date.today()
    y, m = today.year, today.month
    total = 0
    for _ in range(months):
        ymd = f"{y:04d}/{m:02d}/01"
        url = f"https://www.tpex.org.tw/www/zh-tw/afterTrading/tradingStock?date={ymd}&code={code}&response=json"
        try:
            data = fetch_json(url)
            tables = data.get("tables", [])
            rows = tables[0].get("data", []) if tables else data.get("aaData", [])
            for row in rows:
                dt = roc_to_iso(row[0])
                vol_shares = parse_int(row[1]) * 1000
                o, h, l, c = parse_float(row[3]), parse_float(row[4]), parse_float(row[5]), parse_float(row[6])
                if c and c > 0:
                    conn.execute(
                        "INSERT OR REPLACE INTO daily_bars(code, date, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (code, dt, o or c, h or c, l or c, c, vol_shares),
                    )
                    total += 1
            conn.commit()
        except Exception as exc:
            print(f"  [上櫃回補略過] {code} {ymd}: {exc}")
        time.sleep(random.uniform(2.8, 4.2))
        m -= 1
        if m == 0:
            m = 12
            y -= 1
    print(f"  [回補完成] 上櫃 {code}：共 {total} 根日 K")
    return total


def backfill_stock_auto(conn, code, months=3):
    row = conn.execute("SELECT market FROM stocks WHERE code=?", (code,)).fetchone()
    if row and row[0] == "上櫃":
        return backfill_tpex_stock(conn, code, months=months)
    if row and row[0] == "上市":
        return backfill_twse_stock(conn, code, months=months)
    total = backfill_twse_stock(conn, code, months=months)
    if total == 0:
        total = backfill_tpex_stock(conn, code, months=months)
    return total


def export_outputs(conn):
    """匯出全市場 JSON（向下相容 v5.1 index.html，新增 chips 欄位）與 16 欄對齊之 CSV"""
    taiex_rows = conn.execute("SELECT date, close FROM taiex_bars ORDER BY date ASC").fetchall()
    taiex_map = {d: c for d, c in taiex_rows}

    inst_rows = conn.execute(
        "SELECT code, date, foreign_net, trust_net, dealer_net, total_net FROM inst_flows"
    ).fetchall()
    inst_map = {(c, d): (fn, tn, dn, tot) for c, d, fn, tn, dn, tot in inst_rows}

    mchips_rows = conn.execute(
        "SELECT date, market, keep_rate, margin_total_lots, short_total_lots, sbl_total_lots FROM market_chips ORDER BY date DESC LIMIT 4"
    ).fetchall()
    market_chips = [
        {
            "date": r[0],
            "market": r[1],
            "keep_rate": r[2],
            "margin_total_lots": r[3],
            "short_total_lots": r[4],
            "sbl_total_lots": r[5],
        }
        for r in mchips_rows
    ]

    stock_rows = conn.execute("SELECT code, name, market, sector FROM stocks ORDER BY code ASC").fetchall()
    stocks_payload = {}
    csv_count = 0

    with open(OUT_CSV, "w", encoding="utf-8-sig", newline="") as f_csv:
        w = csv.writer(f_csv)
        w.writerow([
            "code", "name", "market", "sector", "date",
            "open", "high", "low", "close", "volume_shares", "volume_lots",
            "taiex_close", "inst_foreign_lots", "inst_trust_lots", "inst_dealer_lots", "inst_total_lots",
        ])
        for code, name, market, sector in stock_rows:
            bars = conn.execute(
                "SELECT date, open, high, low, close, volume FROM daily_bars WHERE code=? ORDER BY date ASC",
                (code,),
            ).fetchall()
            if not bars:
                continue
            ohlcv = []
            h52 = 0.0
            for dt, o, h, l, c, vol in bars[-260:]:
                if h > h52:
                    h52 = h
                ohlcv.append([dt, o, h, l, c, vol])
                inst_vals = inst_map.get((code, dt), ("", "", "", ""))
                w.writerow([
                    code, name, market, sector, dt,
                    o, h, l, c, vol, round(vol / 1000.0),
                    taiex_map.get(dt, ""),
                    inst_vals[0], inst_vals[1], inst_vals[2], inst_vals[3],
                ])
                csv_count += 1
            inst_row = conn.execute(
                "SELECT date, foreign_net, trust_net, dealer_net, total_net FROM inst_flows WHERE code=? ORDER BY date DESC LIMIT 1",
                (code,),
            ).fetchone()
            inst_obj = {
                "date": inst_row[0],
                "foreign": inst_row[1],
                "trust": inst_row[2],
                "dealer": inst_row[3],
                "total": inst_row[4],
            } if inst_row else None

            chips_row = conn.execute(
                "SELECT date, margin_bal, short_bal, sbl_short_bal, short_margin_ratio FROM margin_sbl WHERE code=? ORDER BY date DESC LIMIT 1",
                (code,),
            ).fetchone()
            chips_obj = {
                "date": chips_row[0],
                "margin_bal": chips_row[1],
                "short_bal": chips_row[2],
                "sbl_short_bal": chips_row[3],
                "short_margin_ratio_pct": chips_row[4],
            } if chips_row else None

            last = ohlcv[-1]
            stocks_payload[f"REAL_{code}"] = {
                "title": f"{code} {name}（{market}・真實 {last[0]}）",
                "short": f"{code} {name}",
                "market": market,
                "sector": sector,
                "h52": h52,
                "today": {"open": last[1], "high": last[2], "low": last[3], "close": last[4], "volume": last[5]},
                "ohlcv": ohlcv,
                **({"inst": inst_obj} if inst_obj else {}),
                **({"chips": chips_obj} if chips_obj else {}),
            }

    payload = {
        "schema_version": "5.2",
        "generated_at": datetime.datetime.now().isoformat(timespec="seconds"),
        "stock_count": len(stocks_payload),
        "market_chips": market_chips,
        "taiex": taiex_map,
        "stocks": stocks_payload,
    }
    with open(OUT_JSON, "w", encoding="utf-8") as f_json:
        json.dump(payload, f_json, ensure_ascii=False, separators=(",", ":"))

    print(f"[匯出完成] {OUT_JSON} ({len(stocks_payload)} 檔個股) 與 {OUT_CSV} ({csv_count} 筆日 K，16 欄完整對齊)。")


def serve_local(port=8787):
    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=os.getcwd())
    socketserver.TCPServer.allow_reuse_address = True
    with socketserver.TCPServer(("127.0.0.1", port), handler) as httpd:
        url = f"http://127.0.0.1:{port}/index.html"
        print(f"\n🚀 本機全市場看盤伺服器已啟動：{url}")
        print("   按 Ctrl+C 結束伺服器。")
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            print("\n已停止本機伺服器。")


def run_self_test():
    """離線驗證核心解析邏輯（TWT93U 剔除合計列、TPEx OpenAPI 3insti、SQLite schema）"""
    mock_twt93u = {
        "stat": "OK",
        "data": [
            ["2330", "台積電", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "15,000,000"],
            ["2454", "聯發科", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "5,000,000"],
            ["", "合計", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "20,000,000"],
        ],
    }
    per_stock, official_tot = parse_twt93u_sbl(mock_twt93u)
    assert per_stock == {"2330": 15000, "2454": 5000}, f"Unexpected per_stock: {per_stock}"
    assert sum(per_stock.values()) == official_tot == 20000, "合計列未正確剔除導致翻倍！"

    mock_3insti = [
        {
            "Date": "1151126",
            "SecuritiesCompanyCode": "3491",
            "ForeignInvestorsIncludeMainlandAreaInvestors-Difference": "1447000",
            "SecuritiesInvestmentTrustCompanies-Difference": "0",
            "Dealers-Difference": "-1353347",
            "TotalDifference": "93653",
        },
        {
            "Date": "1151126",
            "SecuritiesCompanyCode": "00411A",
            "TotalDifference": "93653",
        },
    ]
    parsed_inst = _parse_tpex_3insti_openapi(mock_3insti)
    assert parsed_inst == [("3491", "2026-11-26", 1447, 0, -1353, 94)], f"Unexpected inst: {parsed_inst}"

    mock_bfij3u = {"stat": "OK", "date": "20261126", "keepRate": 161.96}
    assert parse_bfij3u_keep_rate(mock_bfij3u) == 161.96, "BFIJ3U keepRate 單物件解析失敗！"

    conn = sqlite3.connect(":memory:")
    init_db(conn)
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    assert {"stocks", "daily_bars", "taiex_bars", "inst_flows", "margin_sbl", "market_chips"}.issubset(tables)
    conn.close()
    print("✅ tw_full_market_sync_v52.py 離線自我測試全數通過（TWT93U 合計防翻倍 / TPEx OpenAPI / SQLite Schema）。")


def main():
    parser = argparse.ArgumentParser(description="台股全市場行情與籌碼同步伺服器 v5.2")
    parser.add_argument("--seed-csv", type=str, default="", help="先從真實 OHLC 基線 CSV 匯入 SQLite")
    parser.add_argument("--skip-sync", action="store_true", help="略過線上抓取，直接匯出或啟動伺服器")
    parser.add_argument("--skip-chips", action="store_true", help="略過信用與借券籌碼端點（僅抓行情與三大法人）")
    parser.add_argument("--backfill", type=str, default="", help="指定回補歷史日 K 代號（逗號分隔）")
    parser.add_argument("--months", type=int, default=3, help="回補月數（預設 3）")
    parser.add_argument("--serve", action="store_true", help="同步完成後啟動本機看盤伺服器")
    parser.add_argument("--port", type=int, default=8787, help="本機伺服器埠號（預設 8787）")
    parser.add_argument("--self-test", action="store_true", help="執行離線解析與資料庫自我測試")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return

    conn = sqlite3.connect(DB_PATH)
    init_db(conn)

    if args.seed_csv:
        seed_from_csv(conn, args.seed_csv)

    if not args.skip_sync:
        sync_taiex(conn)
        sync_twse_daily(conn)
        time.sleep(random.uniform(1.0, 1.8))
        sync_tpex_daily(conn)
        time.sleep(random.uniform(1.0, 1.8))
        sync_twse_inst(conn)
        time.sleep(random.uniform(1.0, 1.8))
        sync_tpex_inst(conn)
        if not args.skip_chips:
            time.sleep(random.uniform(1.0, 1.8))
            sync_twse_margin_sbl(conn)
            time.sleep(random.uniform(1.0, 1.8))
            sync_tpex_margin_sbl(conn)

    if args.backfill:
        codes = [c.strip() for c in args.backfill.split(",") if ORDINARY_STOCK_RE.match(c.strip())]
        for code in codes:
            backfill_stock_auto(conn, code, months=args.months)

    export_outputs(conn)
    conn.close()

    if args.serve:
        serve_local(port=args.port)


if __name__ == "__main__":
    main()
