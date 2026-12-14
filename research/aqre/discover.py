"""Bounded public metadata only. No code, abstracts, full text or credentials."""
import argparse
import datetime as dt
import json
import re
from pathlib import Path
from urllib.parse import urlencode, urlparse
from urllib.request import Request, urlopen, HTTPRedirectHandler, build_opener
import xml.etree.ElementTree as ET
from .engine import digest,hypotheses
from .registry import update_registry, derivative_proposals

MAX_BYTES=512*1024
QUERIES=(
 ("crossref","https://api.crossref.org/works?"+urlencode({"query":"cryptocurrency time series momentum volatility volume trading","rows":8,"select":"DOI,title,published,license,author"})),
 ("arxiv","https://export.arxiv.org/api/query?"+urlencode({"search_query":"cat:q-fin.TR AND (ti:momentum OR ti:volatility)","start":0,"max_results":8})),
 ("github","https://api.github.com/search/repositories?"+urlencode({"q":"quantitative research qlib in:name,description","per_page":8,"sort":"stars"})),
)
class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*a,**k):return None

def fetch(url):
    if url not in dict(QUERIES).values():raise ValueError("unapproved URL")
    with build_opener(NoRedirect()).open(Request(url,headers={"User-Agent":"Rupaiyya-AQRE/1.0 metadata-only", "Accept":"application/json, application/atom+xml"}),timeout=15) as f:
        data=f.read(MAX_BYTES+1)
        if len(data)>MAX_BYTES:raise ValueError("oversized response")
        return data

def clean(x,limit=300):
    if not isinstance(x,str):return ""
    return " ".join(x.split())[:limit]
def record(provider,ident,title,url,license_hint="",published="",authors=()):
    if not ident or not title:raise ValueError("missing metadata")
    u=urlparse(url)
    if u.scheme!="https" or u.hostname not in {"doi.org","arxiv.org","github.com"} or u.username or u.password:
        raise ValueError("unexpected provenance URL")
    return {"id":digest({"provider":provider,"identity":ident}),"provider":provider,"identity":ident,"title":clean(title),"url":url,"license_hint":clean(license_hint),"published":clean(published,32),"authors":[clean(a,100) for a in list(authors)[:10]],"review_state":"REVIEW_REQUIRED","reuse":"metadata_only; license and mathematics not reviewed"}
def parse(provider,data):
    rows=[]
    if provider=="crossref":
        for x in json.loads(data)["message"]["items"][:8]:
            doi=x.get("DOI","").lower()
            if not re.fullmatch(r"10\.\d{4,9}/[A-Za-z0-9._;()/+:-]{1,200}",doi) or not x.get("title"):continue
            lic=(x.get("license") or [{}])[0].get("URL","")
            parts=(x.get("published") or {}).get("date-parts") or [[]]
            pub="-".join(map(str,parts[0]))
            authors=[" ".join([a.get("given",""),a.get("family","")]) for a in x.get("author",[])[:10]]
            rows.append(record(provider,doi,x["title"][0],"https://doi.org/"+doi,lic,pub,authors))
    elif provider=="arxiv":
        if b"<!DOCTYPE" in data.upper() or b"<!ENTITY" in data.upper():raise ValueError("XML declarations forbidden")
        root=ET.fromstring(data);ns={"a":"http://www.w3.org/2005/Atom"}
        for x in root.findall("a:entry",ns)[:8]:
            ident=x.findtext("a:id","",ns).split("/abs/")[-1]
            if not re.fullmatch(r"[A-Za-z0-9./-]{4,80}",ident):continue
            authors=[a.findtext("a:name","",ns) for a in x.findall("a:author",ns)]
            rows.append(record(provider,ident,x.findtext("a:title","",ns),"https://arxiv.org/abs/"+ident,"descriptive metadata CC0; paper license unverified",x.findtext("a:published","",ns),authors))
    elif provider=="github":
        for x in json.loads(data)["items"][:8]:
            name=x.get("full_name","")
            if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+",name):continue
            rows.append(record(provider,str(x["id"]),name,"https://github.com/"+name,(x.get("license") or {}).get("spdx_id",""),x.get("updated_at","")))
    else:raise ValueError("unsupported provider")
    return rows
def run(fetcher=fetch):
    records={};outcomes={}
    for provider,url in QUERIES:
        try:
            data=fetcher(url);r=parse(provider,data)
            for x in r:records[x["id"]]=x
            outcomes[provider]={"status":"METADATA_ONLY","count":len(r),"response_sha256":__import__("hashlib").sha256(data).hexdigest()}
        except Exception as exc:
            # Do not retry or expose response bodies or secret-bearing errors.
            outcomes[provider]={"status":"BLOCKED_OR_FAILED","error_type":type(exc).__name__}
    return {"schema":"aqre-discovery-v1","date":dt.datetime.now(dt.timezone.utc).date().isoformat(),"sources":sorted(records.values(),key=lambda r:r["id"]),"providers":outcomes,"hypotheses":hypotheses(),"blocked_derivatives":derivative_proposals(),"promotion_authorized":False}
def main():
    p=argparse.ArgumentParser();p.add_argument("--state",type=Path,required=True);a=p.parse_args()
    a.state.mkdir(parents=True,exist_ok=True);day=dt.datetime.now(dt.timezone.utc).date().isoformat();path=a.state/(day+".json")
    if path.exists():
        r=json.loads(path.read_text());update_registry(a.state,r)
        print("AQRE_DAILY_ALREADY_RECORDED");return
    r=run();payload=json.dumps(r,indent=2,sort_keys=True,allow_nan=False)+"\n"
    with path.open("x") as f:f.write(payload)
    if path.read_text()!=payload:raise RuntimeError("readback mismatch")
    update_registry(a.state,r)
    print("AQRE_DISCOVERY_REPORT",json.dumps({"date":day,"sources":len(r["sources"]),"hypotheses":len(r["hypotheses"]),"providers":r["providers"],"promotion_authorized":False}))
if __name__=="__main__":main()
