import datetime, json, os, re, urllib.error, urllib.parse, urllib.request
from pathlib import Path
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import ChatMessage, ChatMessageRole

MODELS = {
    "gpt_120b": "databricks-gpt-oss-120b", "gpt_20b": "databricks-gpt-oss-20b",
    "qwen35": "databricks-qwen35-122b-a10b", "qwen3": "databricks-qwen3-next-80b-a3b-instruct",
    "gemma": "databricks-gemma-3-12b", "llama_8b": "databricks-meta-llama-3-1-8b-instruct",
    "llama_70b": "databricks-meta-llama-3-3-70b-instruct", "llama4": "databricks-llama-4-maverick",
}
ROUTING = {
    "audit_math": ["gpt_120b", "qwen35", "llama4"],
    "feature_coding": ["qwen3", "qwen35", "gpt_120b"],
    "compliance_summary": ["gemma", "llama_70b", "qwen3"],
}

def _clean_url(u: str) -> str:
    u = (u or "").strip().rstrip("/")
    return re.sub(r"/rest/v1$", "", ("https://" + u if u and not u.startswith("http") else u))

def _headers(key: str, extra: dict | None = None) -> dict:
    h = {"apikey": key, "Accept": "application/json"}
    if not key.startswith("sb_secret_"):
        h["Authorization"] = f"Bearer {key}"
    if extra:
        h.update(extra)
    return h

def _sb_get(url: str, key: str, query: str) -> tuple[list, str]:
    req = urllib.request.Request(f"{_clean_url(url)}/rest/v1/{query}", headers=_headers(key))
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            body = r.read().decode("utf-8", errors="replace").strip()
            if not body: return [], f"empty_http_{r.status}"
            data = json.loads(body)
            return (data if isinstance(data, list) else []), "ok"
    except urllib.error.HTTPError as e:
        return [], f"http_{e.code}:{e.read().decode('utf-8', errors='replace')[:140]}"
    except Exception as e:
        return [], f"err:{type(e).__name__}:{str(e)[:100]}"

def _sb_upsert_state(url: str, key: str, doc_id: str, payload: dict) -> str:
    base = _clean_url(url)
    if not base or not key: return "skipped_no_env"
    body = json.dumps({"collection": "app_state", "document_id": doc_id, "payload": payload}).encode("utf-8")
    req = urllib.request.Request(
        f"{base}/rest/v1/rupaiyya_documents?on_conflict=collection,document_id", data=body, method="POST",
        headers=_headers(key, {"Content-Type": "application/json", "Prefer": "resolution=merge-duplicates,return=minimal"}),
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return f"ok_http_{r.status}"
    except urllib.error.HTTPError as e:
        return f"http_{e.code}:{e.read().decode('utf-8', errors='replace')[:120]}"
    except Exception as e:
        return f"err:{type(e).__name__}"

def fetch_supabase_weekly_summary(days: int = 7) -> dict:
    url = _clean_url(os.environ.get("SUPABASE_URL", ""))
    key = (os.environ.get("SUPABASE_SERVICE_ROLE_KEY") or os.environ.get("SUPABASE_SECRET_KEY") or "").strip()
    if not url or not key:
        return {"source": "dry_run_no_supabase_env", "window_days": days, "paper_outcomes": {"total_closed": 0, "win_rate": 0.0, "net_r": 0.0, "by_symbol": {}}, "composite_shadow_docs": 0}
    since = urllib.parse.quote((datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ"), safe="")
    outcomes, st1 = _sb_get(url, key, f"rupaiyya_paper_outcomes?select=signal_id,close_reason,realized_r,net_return_pct&closed_at=gte.{since}&limit=2000")
    plans_list, st2 = (_sb_get(url, key, "rupaiyya_paper_plans?select=signal_id,symbol,side&limit=5000") if outcomes else ([], "skipped"))
    plans = {p["signal_id"]: p for p in plans_list if isinstance(p, dict) and "signal_id" in p}
    by_sym, wins, tot_r, tot_pct = {}, 0, 0.0, 0.0
    for row in outcomes:
        if not isinstance(row, dict): continue
        rv, pv = float(row.get("realized_r") or 0.0), float(row.get("net_return_pct") or 0.0)
        sym = plans.get(row.get("signal_id"), {}).get("symbol", "UNKNOWN")
        wins += int(rv > 0); tot_r += rv; tot_pct += pv
        s = by_sym.setdefault(sym, {"trades": 0, "wins": 0, "net_r": 0.0, "net_pct": 0.0, "sl_hits": 0})
        s["trades"] += 1; s["wins"] += int(rv > 0); s["net_r"] = round(s["net_r"] + rv, 4)
        s["net_pct"] = round(s["net_pct"] + pv, 4); s["sl_hits"] += int(row.get("close_reason") == "sl")
    for s in by_sym.values():
        s["win_rate"] = round(s.pop("wins") / max(s["trades"], 1), 3)
    docs, st3 = _sb_get(url, key, f"rupaiyya_documents?select=collection&collection=in.(paper_composite_outcomes,okx_5m_shadow_outcomes)&updated_at=gte.{since}&limit=500")
    return {
        "source": "supabase_live", "supabase_status": {"outcomes": st1, "plans": st2, "docs": st3}, "window_days": days,
        "paper_outcomes": {"total_closed": len(outcomes), "win_rate": round(wins / max(len(outcomes), 1), 3), "net_r": round(tot_r, 4), "net_pct": round(tot_pct, 4), "by_symbol": by_sym},
        "composite_shadow_docs": len(docs),
    }

def ask_committee(prompt: str, task: str = "audit_math", max_tokens: int = 1024) -> dict:
    w, errors = WorkspaceClient(), []
    for alias in ROUTING.get(task, ROUTING["audit_math"]):
        ep = MODELS[alias]
        try:
            resp = w.serving_endpoints.query(
                name=ep, max_tokens=max_tokens, temperature=0.1,
                messages=[ChatMessage(role=ChatMessageRole.SYSTEM, content="You are Rupaiyya Quant Auditor. Be concise."), ChatMessage(role=ChatMessageRole.USER, content=prompt)],
            )
            c = resp.choices[0].message.content
            ans = ("".join(x.get("text", "") if isinstance(x, dict) else str(x) for x in c) if isinstance(c, list) else str(c or "")).strip()
            if not ans: raise ValueError("Empty output")
            return {"status": "ok", "model_alias": alias, "endpoint": ep, "answer": ans, "fallback_errors": errors}
        except Exception as e:
            errors.append(f"{alias}: {e}")
    raise RuntimeError(f"Failed {task}: {errors}")

def _safe_parse_overrides(text: str) -> dict:
    for m in re.finditer(r"\{[^{}]*(?:\{[^{}]*\}[^{}]*)*\}", text, flags=re.DOTALL):
        try:
            obj = json.loads(m.group(0))
            if isinstance(obj, dict): return obj
        except Exception:
            continue
    return {"pause_symbols": [], "risk_multiplier": 1.0, "drift_notes": text[:300]}

def run_end_to_end_weekly_job(out_dir: str) -> dict:
    summary = fetch_supabase_weekly_summary(days=7)
    out = Path(out_dir); out.mkdir(parents=True, exist_ok=True)
    ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    audit = ask_committee(f"Audit 7d outcomes and return ONLY valid JSON keys [pause_symbols, risk_multiplier, drift_notes]: {json.dumps(summary)}", "audit_math", 1024)
    feat = ask_committee(f"Write 1 concise vectorized Python filter rule (max 5 lines) to cut SL hits: {json.dumps(summary)}", "feature_coding", 1024)
    dig = ask_committee(f"Write a 3-bullet plain-English trader & compliance digest: {json.dumps(summary)}", "compliance_summary", 512)
    ov = _safe_parse_overrides(audit["answer"])
    ov_payload = {"updated_utc": ts, "source": summary["source"], "pause_symbols": ov.get("pause_symbols", []), "risk_multiplier": ov.get("risk_multiplier", 1.0), "drift_notes": ov.get("drift_notes", "")}
    full_doc = {"timestamp_utc": ts, "input_summary": summary, "overrides": ov_payload, "audit": audit, "feature_proposal": feat, "weekly_digest": dig}
    (out / "latest_weekly_report.json").write_text(json.dumps(full_doc, indent=2))
    (out / "regime_overrides.json").write_text(json.dumps(ov_payload, indent=2))
    sb_write = _sb_upsert_state(os.environ.get("SUPABASE_URL", ""), os.environ.get("SUPABASE_SERVICE_ROLE_KEY") or os.environ.get("SUPABASE_SECRET_KEY") or "", "weekly_ai_committee", full_doc)
    return {"timestamp_utc": ts, "source": summary["source"], "supabase_status": summary.get("supabase_status"), "supabase_app_state_write": sb_write, "models": {"audit": audit["model_alias"], "feature": feat["model_alias"], "digest": dig["model_alias"]}, "overrides": ov_payload}
