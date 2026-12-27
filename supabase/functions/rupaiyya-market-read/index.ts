import { decodeProtectedHeader, importX509, jwtVerify } from "npm:jose@5.9.6";
const project = "rupaiyya-7f2bf";
const issuer = "https://securetoken.google.com/" + project;
const certUrl = "https://www.googleapis.com/robot/v1/metadata/x509/securetoken@system.gserviceaccount.com";
let certificates: Record<string,string> = {};
let expires = 0;
const reply = (status:number,value:Record<string,unknown>) => new Response(JSON.stringify(value),{status,headers:{"Content-Type":"application/json","Cache-Control":"no-store"}});
// Market documents change only every five minutes, but were served uncompressed
// with no-store, so every app poll downloaded the full catalogue and counted
// against Supabase egress. Serve them with a strong ETag, short private
// caching (responses are authenticated, so never public/shared caching) and
// gzip when the client accepts it. Body format is unchanged.
const documentReply = async(req:Request,value:Record<string,unknown>)=>{
  const body=new TextEncoder().encode(JSON.stringify(value));
  const digest=await crypto.subtle.digest("SHA-256",body);
  const etag='"'+Array.from(new Uint8Array(digest),b=>b.toString(16).padStart(2,"0")).join("")+'"';
  const headers:Record<string,string>={"Content-Type":"application/json","ETag":etag,
    "Cache-Control":"private, max-age=60, must-revalidate","Vary":"Accept-Encoding, Authorization"};
  const ifNoneMatch=req.headers.get("If-None-Match")||"";
  if(ifNoneMatch.split(",").some(tag=>tag.trim()===etag||tag.trim()==="*"))
    return new Response(null,{status:304,headers});
  if(/\bgzip\b/.test(req.headers.get("Accept-Encoding")||"")){
    const gzipped=new Response(body).body!.pipeThrough(new CompressionStream("gzip"));
    return new Response(gzipped,{status:200,headers:{...headers,"Content-Encoding":"gzip"}});
  }
  return new Response(body,{status:200,headers});
};
Deno.serve(async(req)=>{
  if(req.method!=="GET") return reply(405,{error:"method_not_allowed"});
  const h=req.headers.get("Authorization")||"";
  if(!h.startsWith("Bearer ")||h.length>12000) return reply(401,{authenticated:false});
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
    const resource=new URL(req.url).searchParams.get("resource");
    const allowed:Record<string,number>={catalogue:900,pulse:900,news:1800};
    if(!resource||!Object.hasOwn(allowed,resource)) return reply(404,{error:"unknown_resource"});
    const service=Deno.env.get("SUPABASE_SERVICE_ROLE_KEY");
    const base=Deno.env.get("SUPABASE_URL");
    if(!service||!base) return reply(503,{error:"unavailable"});
    const url=new URL(base+"/rest/v1/rupaiyya_documents");
    url.searchParams.set("collection","eq.app_state");
    url.searchParams.set("document_id","eq."+resource);
    url.searchParams.set("select","payload");
    url.searchParams.set("limit","1");
    const r=await fetch(url,{headers:{apikey:service,Authorization:"Bearer "+service,"Accept-Encoding":"gzip"},signal:AbortSignal.timeout(8000)});
    if(!r.ok) return reply(503,{error:"unavailable"});
    const rows=await r.json();
    const raw=rows?.[0]?.payload?.json;
    if(typeof raw!=="string"||raw.length>1000000) return reply(503,{error:"unavailable"});
    const doc=JSON.parse(raw);
    const updated=doc.updated_at;
    const age=Date.now()-updated;
    if(typeof updated!=="number"||!Number.isFinite(updated)||age<0||age>allowed[resource]*1000||doc.fresh!==true)
      return reply(503,{error:"stale_source"});
    if((resource==="catalogue"&&!Array.isArray(doc.markets))||(resource==="news"&&!Array.isArray(doc.stories)))
      return reply(503,{error:"invalid_source"});
    return documentReply(req,{data:doc,source:"SUPABASE_MIRROR"});
  }catch{ return reply(401,{authenticated:false}); }
});
