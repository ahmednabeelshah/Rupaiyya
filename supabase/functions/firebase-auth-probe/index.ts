import { decodeProtectedHeader, importX509, jwtVerify } from "npm:jose@5.9.6";
const project = "rupaiyya-7f2bf";
const issuer = "https://securetoken.google.com/" + project;
const certUrl = "https://www.googleapis.com/robot/v1/metadata/x509/securetoken@system.gserviceaccount.com";
let certificates: Record<string,string> = {};
let expires = 0;
const reply = (status:number,value:Record<string,unknown>) => new Response(JSON.stringify(value),{status,headers:{"Content-Type":"application/json","Cache-Control":"no-store"}});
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
    return reply(200,{authenticated:true,scope:"staging_probe_only"});
  }catch{ return reply(401,{authenticated:false}); }
});
