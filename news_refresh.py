import os,json,time,re,hashlib,requests,firebase_admin,xml.etree.ElementTree as ET
from firebase_admin import credentials,firestore
from email.utils import parsedate_to_datetime
from concurrent.futures import ThreadPoolExecutor
feeds={'CoinDesk':'https://www.coindesk.com/arc/outboundfeeds/rss/','Cointelegraph':'https://cointelegraph.com/rss','Decrypt':'https://decrypt.co/feed/'}
now=int(time.time())
def fetch(pair):
 source,url=pair; items=[]
 try:
  r=requests.get(url,timeout=15); r.raise_for_status()
  if len(r.content)>2000000: raise ValueError('RSS too large')
  for x in ET.fromstring(r.content).findall('.//item'):
   try:
    title=(x.findtext('title') or '').strip(); link=(x.findtext('link') or '').strip(); published=int(parsedate_to_datetime(x.findtext('pubDate')).timestamp())
    if not title or not link.startswith('https://') or not 0<published<=now+300: continue
    words=set(re.findall('[a-z]+',title.lower())); bull=bool(words.intersection({'rally','surge','soars','approval','inflows','gains'})); bear=bool(words.intersection({'crash','plunge','hack','exploit','outflows','losses'})); label='BULLISH' if bull and not bear else 'BEARISH' if bear and not bull else 'NEUTRAL'
    items.append(dict(id=hashlib.sha256(link.encode()).hexdigest()[:24],headline=title,title=title,source=source,published_at=published*1000,url=link,symbols=[],impact=label,sentiment=label,sentiment_method='headline_keyword_heuristic'))
   except Exception: continue
 except Exception as e: print(source,type(e).__name__)
 print(source,len(items)); return items
with ThreadPoolExecutor(max_workers=3) as pool: batches=list(pool.map(fetch,feeds.items()))
items=[i for batch in batches for i in batch]
assert items,'No valid RSS stories; cache preserved'
firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ['FIREBASE_SA_JSON'])))
db=firestore.client(); ref=db.collection('app_state').document('news'); old=ref.get().to_dict() or {}; cache=json.loads(old.get('json','{}')).get('stories',[]); merged={x['url']:x for x in items}
for x in cache:
 if isinstance(x,dict) and isinstance(x.get('published_at'),(int,float)) and (now-172800)*1000<=x['published_at']<=(now+300)*1000 and isinstance(x.get('url'),str): merged.setdefault(x['url'],x)
stories=sorted(merged.values(),key=lambda x:x['published_at'],reverse=True)[:40]; payload=dict(updated_at=now*1000,fresh=(now-stories[0]['published_at']/1000)<21600,partial=any(not b for b in batches),count=len(stories),stories=stories); ref.set(dict(json=json.dumps(payload),updated_at=now),merge=True); print('Published',len(stories),'stories')
