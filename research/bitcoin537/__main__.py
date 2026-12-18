"""Usage: python -m research.bitcoin537 < synchronized_feed_bundle.json

Input:
{"symbol":"BTCUSDT","asof_ms":1790000000000,
 "feeds":{"5m":{"BTCUSDT":[Binance closed kline rows]}},
 "zones":[{"symbol":"BTCUSDT","timeframe":"5m","kind":"DEMAND",
           "known_at_ms":1790000000000,"low":1,"high":2}]}
Authentic licensed dominance bars are given under "30m" with key "USDT.D";
no inverse price or Binance-USDT spot proxy is accepted as dominance.
"""
import json
import sys
from .engine import evaluate

def main():
    request=json.load(sys.stdin)
    result=evaluate(request["symbol"],request["feeds"],
                    int(request["asof_ms"]),request.get("zones",[]),
                    request.get("provenance"))
    json.dump(result,sys.stdout,sort_keys=True,allow_nan=False)
    sys.stdout.write("\n")

if __name__ == "__main__":
    main()
