import os, json, modal, pandas as pd
from collections import defaultdict

app = modal.App("rupaiyya-setup-audit")

@app.function(region="ap", image=modal.Image.debian_slim().pip_install("firebase-admin", "pandas"), secrets=[modal.Secret.from_name("rupaiyya-firebase")], timeout=120)
def audit():
    import firebase_admin
    from firebase_admin import credentials, firestore
    if not firebase_admin._apps:
        firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ["SERVICE_ACCOUNT_JSON"])))
    db = firestore.client()
    st = defaultdict(lambda: {"b": "", "n": 0, "w": 0, "l": 0, "r": 0.0, "sr": 0.0})
    total_docs = 0
    for doc in db.collection("signals").stream():
        total_docs += 1
        d = doc.to_dict() or {}
        if d.get("global_status", "") in ("OPEN", "DISCONTINUED"):
            continue
        sid = d.get("setup_id") or doc.id.split("_")[0]
        raw_r = d.get("actual_outcome_r") if d.get("actual_outcome_r") is not None else (d.get("shadow_outcome_r") or 0.0)
        r, sr = float(raw_r), float(d.get("shadow_outcome_r") or 0.0)
        row = st[sid]
        row["b"] = d.get("batch_id") or row["b"]
        row["n"] += 1
        row["w"] += 1 if r > 0 else 0
        row["l"] += 1 if r < 0 else 0
        row["r"] += r
        row["sr"] += sr
    print(f"TOTAL_SIGNALS_DOCS: {total_docs} | CLOSED_SETUPS: {len(st)}")
    if not st:
        print("NO_CLOSED_SIGNALS_YET")
        return
    df = pd.DataFrame([{"setup_id": k, "batch_id": v["b"], "trades": v["n"], "losses": v["l"], "win_rate_%": round((v["w"]/v["n"])*100, 1), "total_r": round(v["r"], 2), "avg_r": round(v["r"]/v["n"], 3), "shadow_r": round(v["sr"], 2)} for k, v in st.items()]).sort_values(["total_r", "losses"], ascending=[True, False])
    print(df.to_string(index=False))

@app.local_entrypoint()
def main():
    audit.remote()
