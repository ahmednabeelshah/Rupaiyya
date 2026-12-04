"""Opt-in, best-effort mirror of shared market documents; Firebase remains authoritative."""
import json,os
from urllib.request import Request,urlopen
from urllib.error import HTTPError

ALLOWED={"catalogue","pulse","news"}
def mirror_market_document(name,payload,merge=True):
    if name not in ALLOWED: return
    key=os.environ.get("SUPABASE_SECRET_KEY","")
    url=os.environ.get("SUPABASE_URL","").rstrip("/")
    if not key or not url:
        print("SUPABASE_MIRROR_NOT_CONFIGURED",name,flush=True)
        return
    if url!="https://tzdttlynhakorlvremwt.supabase.co":
        print("SUPABASE_MIRROR_INVALID_TARGET",name,flush=True);return
    body=json.dumps({"documents":[{"collection":"app_state","document_id":name,"payload":payload,"merge":merge}]},allow_nan=False).encode()
    headers={"apikey":key,"Content-Type":"application/json","Accept":"application/json"}
    if not key.startswith("sb_secret_"): headers["Authorization"]="Bearer "+key
    try:
        with urlopen(Request(url+"/rest/v1/rpc/rupaiyya_write_documents",data=body,headers=headers),timeout=10) as response:
            if json.load(response)!=1: raise RuntimeError("Unexpected write count")
        print("SUPABASE_MIRROR_OK",name,flush=True)
    except HTTPError as exc:
        print("SUPABASE_MIRROR_FAILED",name,"HTTP",exc.code,flush=True)
    except Exception as exc:
        print("SUPABASE_MIRROR_FAILED",name,type(exc).__name__,flush=True)
