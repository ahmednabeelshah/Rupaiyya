"""Independent public RSS news refresh. No market or trade writes."""

import hashlib
import json
import os
import re
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from email.utils import parsedate_to_datetime

import requests


FEEDS = {'CoinDesk': 'https://www.coindesk.com/arc/outboundfeeds/rss/', 'Cointelegraph': 'https://cointelegraph.com/rss', 'Decrypt': 'https://decrypt.co/feed/', 'CryptoSlate': 'https://cryptoslate.com/feed/', 'The Block': 'https://www.theblock.co/rss.xml', 'Cryptonews': 'https://cryptonews.com/news/feed/', 'Bitcoin.com News': 'https://news.bitcoin.com/feed/', 'Bitcoin Magazine': 'https://bitcoinmagazine.com/feed', 'CryptoPotato': 'https://cryptopotato.com/feed/', 'The Defiant': 'https://thedefiant.io/feed', 'AMBCrypto': 'https://ambcrypto.com/feed/', 'BeInCrypto': 'https://beincrypto.com/feed/', 'U.Today': 'https://u.today/rss', 'Bitcoinist': 'https://bitcoinist.com/feed/', 'CryptoBriefing': 'https://cryptobriefing.com/feed/'}


def impact(title):
    # Conservative directional headline cues; conflicting cues remain neutral.
    positive = re.search(r"\b(rally|rallies|rallied|rebounds?|recovery|surges?|soars?|climbs?|rises?|jumps?|inflows?|record high|all.time high|gains?|bullish|breaks? above|approval|adoption|accumulat(?:ion|es)|buying pressure|price increases?)\b", title, re.I)
    negative = re.search(r"\b(crash(?:es)?|plunges?|falls?|drops?|declines?|slumps?|hack(?:ed|s)?|exploits?|outflows?|sell.off|losses?|bearish|depeg(?:s|ged)?|scam(?:s)?|fraud|crackdown|liquidations?|breaks? below|selling pressure|price decreases?)\b", title, re.I)
    if re.search(r"\b(volume|funding|open interest)\b", title, re.I) and not re.search(r"\b(price|rally|losses|outflows?|inflows?)\b",title,re.I):
        return "NEUTRAL"
    if positive and not negative: return "BULLISH"
    if negative and not positive: return "BEARISH"
    return "NEUTRAL"


def fetch_feed(source, url, now):
    try:
        response = requests.get(url, headers={'User-Agent': 'Mozilla/5.0 (compatible; RupaiyyaNews/1.0)'}, timeout=(5, 15))
        response.raise_for_status()
        if len(response.content) > 2_000_000:
            raise ValueError("RSS response too large")
        articles = []
        for item in ET.fromstring(response.content).findall(".//item"):
            title = (item.findtext("title") or "").strip()
            link = (item.findtext("link") or "").strip()
            try:
                published = int(parsedate_to_datetime(item.findtext("pubDate")).timestamp())
            except (TypeError, ValueError, OverflowError):
                continue
            if not title or not link.startswith("https://") or published < now - 172800 or published > now + 300:
                continue
            label = impact(title)
            articles.append({
                "id": hashlib.sha256(link.encode()).hexdigest()[:24],
                "title": title,
                "headline": title,
                "source": source,
                "published_at": published * 1000,
                "url": link,
                "symbols": [],
                "impact": label,
                "sentiment": label,
                "sentiment_method": "headline_keyword_heuristic",
                "disclaimer": "Informational headline classification only; not a price prediction.",
            })
        print(f"{source}: {len(articles)} valid stories")
        return articles
    except Exception as exc:
        print(f"{source}: {type(exc).__name__}")
        return []


import sbdocs


def publish(data):
    """Supabase is authoritative; Firestore is a best-effort secondary copy."""
    sbdocs.write("app_state", "news", data, merge=True)
    if not os.environ.get("FIREBASE_SA_JSON"):
        return

    def to_firestore():
        import firebase_admin
        from firebase_admin import credentials, firestore

        app = firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ["FIREBASE_SA_JSON"])))
        try:
            firestore.client(app=app).collection("app_state").document("news").set(data, merge=True)
        finally:
            firebase_admin.delete_app(app)

    sbdocs.firestore_best_effort("news", to_firestore)


def main():
    # Duplicate-schedule guard: scalp_5m already calls this workflow every
    # five minutes; the standalone cron only doubles egress. See
    # sbdocs.standalone_schedule_run.
    if sbdocs.standalone_schedule_run("Rupaiyya News Refresh"):
        print("Standalone news refresh schedule skipped; scalp_5m owns the cadence")
        return
    now = int(time.time())
    previous = sbdocs.read("app_state", "news")
    try:
        previous_payload = json.loads(previous.get("json") or "{}")
    except (TypeError, ValueError):
        previous_payload = {}
    if isinstance(previous_payload, dict) and previous_payload.get("classifier_version") == "v2" and 0 <= now-int(previous.get("updated_at") or 0)<110:
        print("News refresh not yet due")
        return
    with ThreadPoolExecutor(max_workers=len(FEEDS)) as pool:
        batches = list(pool.map(lambda pair: fetch_feed(*pair, now), FEEDS.items()))
    incoming = [article for batch in batches for article in batch]
    old = previous
    if not incoming:
        try:
            payload = json.loads(old.get("json", "{}"))
            if payload:
                payload.update(fresh=False, partial=True, last_attempt_at=now*1000)
                data={"json":json.dumps(payload)}
                publish(data)
        except (TypeError, ValueError, AttributeError):
            pass
        raise RuntimeError("All news feeds failed; existing cache retained")
    try:
        cached = json.loads(old.get("json", "{}" )).get("stories", [])
    except (TypeError, ValueError, AttributeError):
        cached = []
    by_url = {}
    for article in incoming:
        by_url[article["url"]] = article
    for article in cached:
        if not isinstance(article, dict):
            continue
        url = article.get("url")
        published = article.get("published_at")
        if isinstance(url, str) and url.startswith("https://") and isinstance(published, (int, float)) and (now - 172800) * 1000 <= published <= (now + 300) * 1000:
            by_url.setdefault(url, article)
    stories = sorted(by_url.values(), key=lambda item: item["published_at"], reverse=True)[:100]
    for article in stories:
        article["impact"] = article["sentiment"] = impact(article.get("headline") or article.get("title") or "")
        article["sentiment_method"] = "headline_keyword_heuristic_v2"
    age = max(0, now - stories[0]["published_at"] / 1000)
    payload = {
        "classifier_version": "v2",
        "updated_at": now * 1000,
        "fresh": age < 5400,
        "last_attempt_at": now * 1000,
        "partial": any(not batch for batch in batches),
        "count": len(stories),
        "stories": stories,
    }
    data={"json":json.dumps(payload),"updated_at":now}
    publish(data)
    print(f"Published {len(stories)} stories; newest age {age / 60:.1f} minutes")


if __name__ == "__main__":
    main()
