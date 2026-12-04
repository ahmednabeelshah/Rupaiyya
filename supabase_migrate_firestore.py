"""Resumable non-destructive migration of server-owned Firestore collections."""
import os, json, math, datetime, base64
import requests
import firebase_admin
from firebase_admin import credentials, firestore
from google.api_core.exceptions import ResourceExhausted

COLLECTIONS = ("app_state","signals","okx_5m_shadow_features","okx_5m_shadow_decisions",
               "okx_5m_shadow_outcomes","paper_composite_decisions","paper_composite_outcomes",
               "paper_composite_outcome_batches","paper_market_snapshots")
PAGE=100
MAX_PAGES=5
MAX_BYTES=2_000_000
URL=os.environ["SUPABASE_URL"].rstrip("/")+"/rest/v1/"
key=os.environ["SUPABASE_SECRET_KEY"]
session=requests.Session()
session.headers.update({"apikey":key,"Content-Type":"application/json","Accept":"application/json"})
if not key.startswith("sb_secret_"): session.headers["Authorization"]="Bearer "+key

def api(method,path,**kwargs):
    response=session.request(method,URL+path,timeout=45,**kwargs)
    if not response.ok:
        raise RuntimeError(f"Supabase {path.split('?')[0]} HTTP {response.status_code}")
    return response.json()

def encode(x):
    if isinstance(x,dict): return {k:encode(v) for k,v in x.items()}
    if isinstance(x,(tuple,list)): return [encode(v) for v in x]
    if isinstance(x,datetime.datetime): return {"__firestore_type":"timestamp","value":x.isoformat()}
    if isinstance(x,bytes): return {"__firestore_type":"bytes","value":base64.b64encode(x).decode()}
    if isinstance(x,float) and not math.isfinite(x): return {"__firestore_type":"nonfinite","value":str(x)}
    if isinstance(x,firestore.DocumentReference): return {"__firestore_type":"reference","value":x.path}
    if isinstance(x,firestore.GeoPoint): return {"__firestore_type":"geopoint","latitude":x.latitude,"longitude":x.longitude}
    if x is None or isinstance(x,(str,int,float,bool)): return x
    raise TypeError(f"Unsupported Firestore value type {type(x).__name__}")

def main():
    progress={r["collection"]:r for r in api("GET","rupaiyya_migration_progress",params={"select":"*"})}
    app=firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ["FIREBASE_SA_JSON"])))
    db=firestore.client(app=app); pages=0; scanned=0; copied=0
    try:
        for name in COLLECTIONS:
            state=progress.get(name,{})
            if state.get("completed"): continue
            cursor=state.get("cursor_id")
            while pages<MAX_PAGES:
                col=db.collection(name)
                q=col.order_by("__name__").limit(PAGE)
                if cursor is not None: q=q.start_after({"__name__":col.document(cursor)})
                rows=list(q.stream(retry=None,timeout=30))
                documents=[]; size=2
                for row in rows:
                    d={"document_id":row.id,"payload":encode(row.to_dict())}
                    n=len(json.dumps(d,allow_nan=False,separators=(",",":")).encode())+1
                    if documents and size+n>MAX_BYTES: break
                    if n>MAX_BYTES: raise RuntimeError("Single source document exceeds migration transport limit")
                    documents.append(d); size+=n
                complete=len(rows)<PAGE and len(documents)==len(rows)
                next_id=documents[-1]["document_id"] if documents else cursor
                result=api("POST","rpc/rupaiyya_import_page",json={"p_collection":name,"p_previous":cursor,
                    "p_next":next_id,"p_documents":documents,"p_complete":complete})
                if result.get("status")!="page_committed": raise RuntimeError("Unexpected migration checkpoint")
                scanned+=result["scanned"];copied+=result["inserted"];pages+=1
                cursor=next_id
                print("MIGRATION_PAGE",name,"scanned",result["scanned"],"inserted",result["inserted"],"complete",complete,flush=True)
                if complete: break
            if pages>=MAX_PAGES: break
    except ResourceExhausted:
        print("MIGRATION_BLOCKED_FIRESTORE_QUOTA",flush=True)
        raise SystemExit(1)
    finally:
        firebase_admin.delete_app(app)
    progress=api("GET","rupaiyya_migration_progress",params={"select":"collection,scanned,inserted,completed"})
    completed={r["collection"] for r in progress if r["completed"]}
    print("MIGRATION_RESULT",json.dumps({"status":"INITIAL_COPY_COMPLETE" if set(COLLECTIONS)<=completed else "CHECKPOINTED","scanned_this_run":scanned,"inserted_this_run":copied,"progress":progress}),flush=True)

if __name__=="__main__": main()
