import { decodeProtectedHeader, importX509, jwtVerify } from "npm:jose@5.9.6";
const project = "rupaiyya-7f2bf";
const issuer = "https://securetoken.google.com/" + project;
const certUrl = "https://www.googleapis.com/robot/v1/metadata/x509/securetoken@system.gserviceaccount.com";
let certificates: Record<string,string> = {};
let expires = 0;
const reply = (status:number,value:Record<string,unknown>) => new Response(JSON.stringify(value),{status,headers:{"Content-Type":"application/json","Cache-Control":"no-store"}});
Deno.serve(async(req)=>{
  if(req.method!=="GET" && req.method!=="POST") return reply(405,{error:"method_not_allowed"});
  const h=req.headers.get("Authorization")||"";
  if(!h.startsWith("Bearer ")||h.length>12000) return reply(401,{authenticated:false});
  let verified = false;
  try{
    const token=h.slice(7);
    const header=decodeProtectedHeader(token);
    if(header.alg!=="RS256"||typeof header.kid!=="string"||!header.kid) return reply(401,{authenticated:false});
    if(Date.now()>=expires){
      const r=await fetch(certUrl,{signal:AbortSignal.timeout(5000)});
      if(!r.ok) return reply(503,{authenticated:false});
      certificates=await r.json();
      const maxAge=Number(r.headers.get("cache-control")?.match(/max-age=(\d+)/)?.[1]||"60");
      expires=Date.now()+Math.max(0,Math.min(maxAge,3600))*1000;
    }
    if(!Object.hasOwn(certificates,header.kid)) return reply(401,{authenticated:false});
    const key=await importX509(certificates[header.kid],"RS256");
    const {payload}=await jwtVerify(token,key,{issuer,audience:project,algorithms:["RS256"],requiredClaims:["iss","aud","sub","iat","exp","auth_time"]});
    const now=Math.floor(Date.now()/1000);
    if(payload.aud!==project||typeof payload.sub!=="string"||!payload.sub||payload.sub.length>128||
       typeof payload.iat!=="number"||payload.iat>now||typeof payload.auth_time!=="number"||payload.auth_time>now)
      return reply(401,{authenticated:false});
    const provider=(payload.firebase as Record<string,unknown>|undefined)?.sign_in_provider;
    if(typeof provider!=="string"||provider==="anonymous") return reply(403,{error:"signed_in_account_required"});
    verified = true;
    const service = Deno.env.get("SUPABASE_SERVICE_ROLE_KEY");
    const base = Deno.env.get("SUPABASE_URL");
    if (!service || !base) return reply(503, {error:"unavailable"});
    const headers = {apikey:service, Authorization:"Bearer "+service, "Content-Type":"application/json"};
    const request = (path:string, init:RequestInit = {}) =>
      fetch(base+"/rest/v1/"+path, {...init, headers, signal:AbortSignal.timeout(8000)});
    if (req.method === "GET") {
      const params = new URL(req.url).searchParams;
      const uid = new URLSearchParams({firebase_uid:"eq."+payload.sub}).toString();
      // scope=mine: the caller needs no signal ids, so approved trades stay listed after a signal leaves the deck.
      // Every active position is returned (the database caps them), plus the 150 latest decisions as history.
      let ids = (params.get("ids") ?? "").split(",").filter(Boolean);
      const mine = params.get("scope") === "mine";
      if (mine) {
        const [active, recent] = await Promise.all([
          request("rupaiyya_paper_positions?select=signal_id&state=in.(armed,open)&order=signal_id.desc&limit=100&"+uid),
          request("rupaiyya_paper_decisions?select=signal_id&order=decided_at.desc,signal_id.desc&limit=150&"+uid),
        ]);
        if (!active.ok || !recent.ok) return reply(503,{error:"unavailable"});
        const rows = [...await active.json(), ...await recent.json()] as {signal_id:string}[];
        ids = [...new Set(rows.map(row => row.signal_id))];
        if (!ids.length) return reply(200,{plans:[], decisions:[], positions:[], outcomes:[], events:[]});
      }
      if (!ids.length || ids.length > 250 || (!mine && ids.length > 200) ||
          ids.some(id => !/^composite_shadow_v1_[0-9]+_[A-Z0-9]{1,24}$/.test(id)))
        return reply(400, {error:"invalid_ids"});
      const query = "signal_id=in.("+ids.join(",")+")";
      const [plans, decisions, positions, outcomes, events] = await Promise.all([
        request("rupaiyya_paper_plans?select="+(mine?"*":"signal_id,expires_at")+"&"+query),
        request("rupaiyya_paper_decisions?select="+(mine?"signal_id,decision,decided_at":"signal_id,decision")+"&"+uid+"&"+query),
        request("rupaiyya_paper_positions?select=*&"+uid+"&"+query),
        request("rupaiyya_paper_outcomes?select=signal_id,closed_at,close_reason,realized_r,net_return_pct&"+uid+"&"+query),
        // Recorded lifecycle events (entry, tp1, sl, tp2, close, expired) so the app can keep a trade's history after closure.
        mine ? request("rupaiyya_paper_events?select=signal_id,event_key,event_at,details&"+uid+"&"+query+"&order=event_at.asc&limit=2000")
             : Promise.resolve(new Response("[]")),
      ]);
      if (![plans, decisions, positions, outcomes, events].every(r=>r.ok)) return reply(503,{error:"unavailable"});
      return reply(200,{plans:await plans.json(), decisions:await decisions.json(), positions:await positions.json(), outcomes:await outcomes.json(), events:await events.json()});
    }
    const raw = await req.text();
    if (raw.length > 1024) return reply(413,{error:"request_too_large"});
    let input;
    try { input=JSON.parse(raw); } catch { return reply(400,{error:"invalid_request"}); }
    if (typeof input?.signal_id !== "string" || !/^composite_shadow_v1_[0-9]+_[A-Z0-9]{1,24}$/.test(input.signal_id) ||
        !["approve","reject"].includes(input.decision)) return reply(400,{error:"invalid_request"});
    const r = await request("rpc/rupaiyya_decide_paper_plan",{method:"POST",body:JSON.stringify({
      p_signal_id:input.signal_id,p_firebase_uid:payload.sub,p_decision:input.decision,
    })});
    const result = await r.json();
    if (!r.ok) {
      if (result.code==="23505") return reply(409,{error:"decision_already_recorded"});
      if (result.code==="P0002") return reply(404,{error:"plan_unavailable"});
      if (result.code==="22023") return reply(409,{error:"plan_expired"});
      if (result.code==="54000") return reply(409,{error:"slot_limit_reached"});
      return reply(503,{error:"unavailable"});
    }
    return reply(200,result);
  } catch { return verified ? reply(503,{error:"unavailable"}) : reply(401,{error:"request_failed"}); }
});
