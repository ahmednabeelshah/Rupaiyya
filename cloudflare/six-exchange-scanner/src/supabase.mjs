const DEFAULT_URL = "https://tzdttlynhakorlvremwt.supabase.co";
const timeoutSignal = (ms) => AbortSignal.timeout(ms);

function config(env) {
  const url = env.SUPABASE_URL || DEFAULT_URL;
  const key = env.SUPABASE_SECRET_KEY;
  if (!key || typeof key !== "string") throw new Error("Supabase secret is not configured");
  const parsed = new URL(url);
  if (parsed.protocol !== "https:" || parsed.hostname !== "tzdttlynhakorlvremwt.supabase.co")
    throw new Error("Supabase endpoint is not allowlisted");
  return { url: parsed.origin, key };
}
function headers(key, prefer) {
  return { apikey:key, Authorization:key.startsWith("sb_secret_")?"Bearer "+key:"Bearer "+key,
    "Content-Type":"application/json", Accept:"application/json", ...(prefer?{Prefer:prefer}:{}) };
}
async function request(env, path, init={}) {
  const {url,key}=config(env);
  const response=await fetch(url+path,{...init,headers:{...headers(key,init.prefer),...init.headers},signal:timeoutSignal(8000)});
  if(!response.ok) {
    const body=(await response.text()).slice(0,300);
    throw new Error("Supabase request failed ("+response.status+"): "+body);
  }
  return response.status===204?null:response.json();
}
export async function readScannerConfiguration(env) {
  const ids="(scalp_5m_params,weekly_ai_committee,pulse)";
  const rows=await request(env,"/rest/v1/rupaiyya_documents?select=document_id,payload&collection=eq.app_state&document_id=in."+ids);
  const docs=Object.fromEntries((rows||[]).map(r=>[r.document_id,r.payload]));
  const raw=docs.scalp_5m_params||{};
  const params={};
  for(const k of ["tbr_long_min","tbr_short_max","vol_z_min","sl_pct","tp1_pct","tp2_pct","ttl_seconds"])
    if(raw[k]!==undefined&&raw[k]!==null) params[k]=Number(raw[k]);
  const committee=docs.weekly_ai_committee||{};
  const overrides=committee.overrides||{};
  let pulse={};
  const pulseText=docs.pulse?.json;
  if(pulseText) {
    try { pulse=typeof pulseText==="string"?JSON.parse(pulseText):pulseText; }
    catch { throw new Error("Invalid authoritative pause configuration"); }
  }
  const paused=[...(overrides.pause_symbols||[]),...(pulse.paused_symbols||[])];
  if(!Array.isArray(paused)||paused.some(x=>typeof x!=="string"))
    throw new Error("Invalid authoritative pause controls");
  return {params,paused:new Set(paused.map(x=>x.toUpperCase()))};
}
export async function publishCandidate(env,payload) {
  const result=await request(env,"/rest/v1/rpc/rupaiyya_publish_scanner_signal",{
    method:"POST",body:JSON.stringify({p_signal:payload}),headers:{"Content-Type":"application/json"}
  });
  return result===true || result?.published===true;
}
