const DEFAULT_URL = "https://tzdttlynhakorlvremwt.supabase.co";
const timeoutSignal = (ms) => AbortSignal.timeout(ms);

function endpoint(env) {
  const url = env.SUPABASE_URL || DEFAULT_URL;
  const parsed = new URL(url);
  if (parsed.protocol !== "https:" || parsed.hostname !== "tzdttlynhakorlvremwt.supabase.co")
    throw new Error("Supabase endpoint is not allowlisted");
  return parsed.origin;
}
function headers(key, prefer, readOnly=false) {
  const out={apikey:key,"Content-Type":"application/json",Accept:"application/json",
    ...(prefer?{Prefer:prefer}:{})};
  // Publishable keys identify the project but are not JWTs. Supabase applies
  // anon RLS when Authorization is omitted. Legacy anon JWTs still work here.
  if(!readOnly && !key.startsWith("sb_secret_")) out.Authorization="Bearer "+key;
  else if(readOnly && key.startsWith("eyJ")) out.Authorization="Bearer "+key;
  return out;
}
async function request(env, path, key, init={}, readOnly=false) {
  const url=endpoint(env);
  if (!key || typeof key !== "string") throw new Error(readOnly
    ? "Supabase publishable key is not configured"
    : "Supabase service key is not configured");
  const response=await fetch(url+path,{...init,headers:{...headers(key,init.prefer,readOnly),...init.headers},signal:timeoutSignal(8000)});
  if(!response.ok) {
    const body=(await response.text()).slice(0,300);
    throw new Error("Supabase request failed ("+response.status+"): "+body);
  }
  return response.status===204?null:response.json();
}
export function parseScannerConfiguration(rows) {
  const docs=Object.fromEntries((rows||[]).map(r=>[r.document_id,r.payload]));
  const raw=docs.scalp_5m_params||{};
  const params={};
  for(const k of ["tbr_long_min","tbr_short_max","vol_z_min","sl_pct","tp1_pct","tp2_pct","ttl_seconds"])
    if(raw[k]!==undefined&&raw[k]!==null) params[k]=Number(raw[k]);
  const overrides=(docs.weekly_ai_committee||{}).overrides||{};
  let pulse={};
  const pulseText=docs.pulse?.json;
  if(pulseText) {
    try { pulse=typeof pulseText==="string"?JSON.parse(pulseText):pulseText; }
    catch { throw new Error("Invalid authoritative pause configuration"); }
  }
  const committeePaused=overrides.pause_symbols??[];
  const pulsePaused=pulse.paused_symbols??[];
  if(!Array.isArray(committeePaused)||!Array.isArray(pulsePaused)||
      [...committeePaused,...pulsePaused].some(x=>typeof x!=="string"))
    throw new Error("Invalid authoritative pause controls");
  return {params,paused:new Set([...committeePaused,...pulsePaused].map(x=>x.toUpperCase()))};
}
export async function readScannerConfiguration(env) {
  const ids="(scalp_5m_params,weekly_ai_committee,pulse)";
  // Shadow scanning only needs public, RLS-filtered configuration reads.
  // Signal publication remains separately gated by the service-role secret.
  const key=env.SUPABASE_PUBLISHABLE_KEY || env.SUPABASE_SECRET_KEY;
  const rows=await request(env,"/rest/v1/rupaiyya_documents?select=document_id,payload&collection=eq.app_state&document_id=in."+ids,key,{},true);
  return parseScannerConfiguration(rows);
}
export async function publishCandidate(env,payload) {
  const key=env.SUPABASE_SECRET_KEY;
  if (!key || typeof key !== "string" || (!key.startsWith("sb_secret_") && !/^eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\./.test(key)))
    throw new Error("Supabase service-role secret is not configured");
  const result=await request(env,"/rest/v1/rpc/rupaiyya_publish_scanner_signal",key,{
    method:"POST",body:JSON.stringify({p_signal:payload}),headers:{"Content-Type":"application/json"}
  });
  return result===true || result?.published===true;
}
