# tw-stock-ta — 台股全市場技術分析選股系統 v5.1

TWSE + TPEx 全市場技術分析選股與看盤系統（獨立 repo，與 twse-quant-agent 策略系統分開）。

- 引擎：`screener_engine.py`（與前端 `index.html` 邏輯 1-to-1）
- 同步：`tw_full_market_sync.py`（TWSE/TPEx 日行情＋三大法人，零第三方相依）
- 排程：`.github/workflows/daily-sync.yml`，週一至週五台灣時間 15:40 自動同步，推回 `tw_full_market.db` / `.json` / `.csv`
- 基線：`tw_stocks_database_43_20261125.csv`（43 檔、3,354 筆，2026-08-03 至 2026-11-25）
- 交接規格：`HANDOVER_SPEC.md`
- Pine Script v6 指標：另見驗證報告（`TW_Screener_v51.pine`，代號 `TWSE:IX0001`、UTF-8）
