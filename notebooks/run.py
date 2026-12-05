# Databricks notebook source
"""Read-only probe: official source depth per exchange, plus Binance backfill run status."""
import json, gzip, urllib.request
from datetime import datetime, timezone

s = int(datetime(2021, 1, 2, tzinfo=timezone.utc).timestamp())
e = s + 6000
P = {
 "gate_arch_spot": "https://download.gatedata.org/spot/candlesticks_5m/202101/BTC_USDT-202101.csv.gz",
 "gate_arch_perp": "https://download.gatedata.org/futures_usdt/candlesticks_5m/202101/BTC_USDT-202101.csv.gz",
 "gate_arch_perp_nov": "https://download.gatedata.org/futures_usdt/candlesticks_5m/202611/BTC_USDT-202611.csv.gz",
 "okx_spot": f"https://www.okx.com/api/v5/market/history-candles?instId=BTC-USDT&bar=5m&after={e*1000}&limit=100",
 "okx_swap": f"https://www.okx.com/api/v5/market/history-candles?instId=BTC-USDT-SWAP&bar=5m&after={e*1000}&limit=100",
 "bitget_spot": f"https://api.bitget.com/api/v3/market/history-candles?category=SPOT&symbol=BTCUSDT&interval=5m&startTime={s*1000}&endTime={e*1000}&limit=100",
 "bitget_perp": f"https://api.bitget.com/api/v3/market/history-candles?category=USDT-FUTURES&symbol=BTCUSDT&interval=5m&startTime={s*1000}&endTime={e*1000}&limit=100",
 "mexc_spot": f"https://api.mexc.com/api/v3/klines?symbol=BTCUSDT&interval=5m&startTime={s*1000}&endTime={e*1000}&limit=20",
 "mexc_perp": f"https://contract.mexc.com/api/v1/contract/kline/BTC_USDT?interval=Min5&start={s}&end={e}",
 "kucoin_spot": f"https://api.kucoin.com/api/v1/market/candles?type=5min&symbol=BTC-USDT&startAt={s}&endAt={e}",
 "kucoin_perp": f"https://api-futures.kucoin.com/api/v1/kline/query?symbol=XBTUSDTM&granularity=5&from={s*1000}&to={e*1000}",
 "bybit_public_root": "https://public.bybit.com/",
 "bybit_kline_dir": "https://public.bybit.com/kline_for_metatrader4/BTCUSDT/2021/",
 "bybit_trading_dir": "https://public.bybit.com/trading/BTCUSDT/",
 "bybit_alt_api": f"https://api.bytick.com/v5/market/kline?category=linear&symbol=BTCUSDT&interval=5&start={s*1000}&limit=5",
 "htx_spot": "https://api.huobi.pro/market/history/kline?symbol=btcusdt&period=5min&size=3",
 "coinbase": f"https://api.exchange.coinbase.com/products/BTC-USD/candles?granularity=300&start={s}&end={e}",
 "bitfinex": f"https://api-pub.bitfinex.com/v2/candles/trade:5m:tBTCUSD/hist?start={s*1000}&limit=3&sort=1",
}
out = []
for name, url in P.items():
    try:
        r = urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "rupaiyya-research"}), timeout=20)
        body = r.read()
        if url.endswith(".gz"):
            text = gzip.decompress(body).decode()
            out.append([name, "OK", f"lines={text.count(chr(10))} head={text[:140]!r}"])
        else:
            out.append([name, str(r.status), f"len={len(body)} {body[:230]!r}"])
    except Exception as ex:
        out.append([name, "ERR", f"{type(ex).__name__} {str(ex)[:90]}"])
try:
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    for r in list(w.jobs.list_runs(job_id=135834287349456, limit=3)):
        full = w.jobs.get_run(run_id=r.run_id)
        err = ""
        for t in full.tasks or []:
            try:
                o = w.jobs.get_run_output(run_id=t.run_id)
                err = (o.error or "") + " | " + (o.logs or "")[-500:]
            except Exception as ex:
                err = str(ex)[:150]
        out.append([f"run_{r.run_id}", f"{full.state.life_cycle_state} {full.state.result_state}", f"{full.run_page_url} {err[:600]}"])
except Exception as ex:
    out.append(["runs", "ERR", str(ex)[:200]])
spark.createDataFrame([(a, b, c) for a, b, c in out], "name STRING, status STRING, detail STRING") \
    .write.mode("overwrite").saveAsTable("workspace.default.rupaiyya_source_probe")
