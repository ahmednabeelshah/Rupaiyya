// Deployed by .github/workflows/deploy-rupaiyya-api.yml (manual). verify_jwt is off in supabase/config.toml:
// callers present Firebase ID tokens, which this function verifies itself (same as rupaiyya-paper-decisions).
//
// One Edge Function that serves the Android client's whole /v1 surface:
//   API_BASE = https://tzdttlynhakorlvremwt.supabase.co/functions/v1/rupaiyya-api
//   request  = API_BASE + "/v1/signals/live"   (the client's paths are unchanged)
//
// Zero-downtime mechanism: routes listed in NATIVE_ROUTES are answered from Supabase; every other /v1/*
// request is proxied unchanged to MODAL_BASE (defaults to the Modal URL already shipped in the app). With
// NATIVE_ROUTES empty (the default) this is a pure pass-through; enable routes one at a time and roll back by
// editing the secret. Remove the Modal default (and secret) in the final retirement step.
import { decodeProtectedHeader, importX509, jwtVerify } from "npm:jose@5.9.6";

const project = "rupaiyya-7f2bf";
const issuer = "https://securetoken.google.com/" + project;
const certUrl = "https://www.googleapis.com/robot/v1/metadata/x509/securetoken@system.gserviceaccount.com";
let certificates: Record<string, string> = {};
let certExpires = 0;

// FastAPI error shape the client already understands (RupaiyyaApi.errorFor).
const err = (status: number, code: string, message: string) =>
  new Response(JSON.stringify({ detail: { code, message } }), { status, headers: { "Content-Type": "application/json", "Cache-Control": "no-store" } });
const ok = (value: unknown) =>
  new Response(JSON.stringify(value), { status: 200, headers: { "Content-Type": "application/json", "Cache-Control": "no-store" } });

async function verify(authHeader: string): Promise<string | null> {
  if (!authHeader.startsWith("Bearer ") || authHeader.length > 12000) return null;
  const token = authHeader.slice(7);
  const header = decodeProtectedHeader(token);
  if (header.alg !== "RS256" || typeof header.kid !== "string" || !header.kid) return null;
  if (Date.now() >= certExpires) {
    const r = await fetch(certUrl, { signal: AbortSignal.timeout(5000) });
    if (!r.ok) throw new Error("certs_unavailable");
    certificates = await r.json();
    const maxAge = Number(r.headers.get("cache-control")?.match(/max-age=(\d+)/)?.[1] || "60");
    certExpires = Date.now() + Math.max(0, Math.min(maxAge, 3600)) * 1000;
  }
  if (!Object.hasOwn(certificates, header.kid)) return null;
  const key = await importX509(certificates[header.kid], "RS256");
  const { payload } = await jwtVerify(token, key, { issuer, audience: project, algorithms: ["RS256"], requiredClaims: ["iss", "aud", "sub", "iat", "exp", "auth_time"] });
  const now = Math.floor(Date.now() / 1000);
  if (typeof payload.sub !== "string" || !payload.sub || payload.sub.length > 128 ||
      typeof payload.iat !== "number" || payload.iat > now || typeof payload.auth_time !== "number" || payload.auth_time > now) return null;
  const provider = (payload.firebase as Record<string, unknown> | undefined)?.sign_in_provider;
  if (typeof provider !== "string" || provider === "anonymous") return null;
  return payload.sub;
}

const MODAL_DEFAULT = "https://nabeelshah900-ns--rupaiyya-api-fastapi-app.us-east.modal.run";
const native = new Set((Deno.env.get("NATIVE_ROUTES") ?? "").split(",").map(s => s.trim()).filter(Boolean));
const rpc = async (name: string, args: Record<string, unknown>) => {
  const base = Deno.env.get("SUPABASE_URL"), key = Deno.env.get("SUPABASE_SERVICE_ROLE_KEY");
  if (!base || !key) throw new Error("not_configured");
  const r = await fetch(`${base}/rest/v1/rpc/${name}`, {
    method: "POST", headers: { apikey: key, Authorization: "Bearer " + key, "Content-Type": "application/json" },
    body: JSON.stringify(args), signal: AbortSignal.timeout(8000),
  });
  if (!r.ok) throw new Error("rpc_" + r.status);
  return await r.json();
};

async function proxyToModal(req: Request, path: string, search: string): Promise<Response> {
  const modal = (Deno.env.get("MODAL_BASE") ?? MODAL_DEFAULT).replace(/\/$/, "");
  if (!modal) return err(501, "NOT_MIGRATED", "This endpoint is not available yet.");
  const headers = new Headers();
  for (const h of ["authorization", "content-type", "accept"]) { const v = req.headers.get(h); if (v) headers.set(h, v); }
  const body = req.method === "GET" || req.method === "HEAD" ? undefined : await req.arrayBuffer();
  try {
    const r = await fetch(modal + path + search, { method: req.method, headers, body, redirect: "manual", signal: AbortSignal.timeout(25000) });
    const out = new Headers({ "Content-Type": r.headers.get("content-type") ?? "application/json", "Cache-Control": "no-store" });
    return new Response(r.body, { status: r.status, headers: out });
  } catch { return err(502, "UPSTREAM_UNAVAILABLE", "The server did not respond."); }
}

Deno.serve(async (req) => {
  const url = new URL(req.url);
  const at = url.pathname.indexOf("/v1/");
  if (at < 0) return err(404, "NOT_FOUND", "Unknown endpoint.");
  const path = url.pathname.slice(at);                    // e.g. /v1/signals/live
  let uid: string | null;
  try { uid = await verify(req.headers.get("Authorization") ?? ""); }
  catch { return err(503, "AUTH_UNAVAILABLE", "Could not verify the session. Try again."); }
  if (!uid) return err(401, "UNAUTHORIZED", "Sign in required.");

  try {
    if (native.has("time") && req.method === "GET" && path === "/v1/time") {
      const now = Date.now();
      return ok({ server_time: new Date(now).toISOString(), server_epoch_ms: now });
    }
    if (native.has("signals_live") && req.method === "GET" && path === "/v1/signals/live")
      return ok(await rpc("rupaiyya_signals_live", { p_uid: uid }));
    // Add further native routes here (trades/*, user/*, manual-trades, alerts, portfolio/*, markets/*, news).
  } catch (e) {
    console.error("native_route_failed", path, (e as Error).message);
    return err(503, "UNAVAILABLE", "Temporarily unavailable.");
  }
  return await proxyToModal(req, path, url.search);
});
