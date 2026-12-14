"""Stable IDs and durable metadata review queue; untrusted data never executes."""
import itertools
import json
import os
from pathlib import Path
from .engine import digest
def derivative_proposals():
    out=[]
    for look,hold,feature in itertools.product((12,24),(3,6),("funding_regime","open_interest_change")):
        spec={"version":"aqre-v1","family":"derivative_momentum","lookback":look,"hold":hold,"filter":feature,"market":"perpetual","required_fields":["point_in_time_"+feature,"actual_funding","contract_spec","fees","spread","margin","liquidation_policy"],"source_ids":["doi:10.1016/j.jfineco.2011.11.003"],"status":"BLOCKED_REQUIRED_DATA","promotion_authorized":False}
        out.append({"id":digest(spec),**spec})
    return out
def update_registry(state,receipt):
    if receipt.get("schema")!="aqre-discovery-v1" or receipt.get("promotion_authorized") is not False:raise ValueError("invalid discovery receipt")
    p=Path(state)/"registry.json"
    r=json.loads(p.read_text()) if p.exists() else {"schema":"aqre-registry-v1","receipts":{},"sources":{},"hypotheses":{}}
    if r.get("schema")!="aqre-registry-v1":raise ValueError("registry schema mismatch")
    day=receipt["date"];sha=digest(receipt)
    if day in r["receipts"] and r["receipts"][day]!=sha:raise ValueError("daily receipt conflict")
    r["receipts"][day]=sha
    for s in receipt["sources"]:
        if s.get("review_state")!="REVIEW_REQUIRED":raise ValueError("source cannot self-review")
        prior=r["sources"].get(s["id"])
        if prior is None:r["sources"][s["id"]]={"first_seen":day,"metadata":s,"review_state":"REVIEW_REQUIRED"}
        elif prior["metadata"]["identity"]!=s["identity"] or prior["metadata"]["provider"]!=s["provider"]:raise ValueError("source identity conflict")
    for spec in receipt["hypotheses"]+receipt.get("blocked_derivatives",[]):
        identity=spec["id"]
        if identity in r["hypotheses"] and r["hypotheses"][identity]["spec"]!=spec:raise ValueError("hypothesis identity conflict")
        if identity not in r["hypotheses"]:r["hypotheses"][identity]={"first_seen":day,"spec":spec,"status":spec.get("status","PREREGISTER_REQUIRED")}
    encoded=json.dumps(r,indent=2,sort_keys=True,allow_nan=False)+"\n"
    tmp=p.with_suffix(".tmp")
    tmp.write_text(encoded);os.replace(tmp,p)
    return {"sources":len(r["sources"]),"hypotheses":len(r["hypotheses"]),"receipts":len(r["receipts"])}
