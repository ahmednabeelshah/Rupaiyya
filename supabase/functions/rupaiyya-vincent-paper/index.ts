// Vincent integration: fixed, machine-only read endpoint. No user rows,
// user-controlled queries, order routing or writes. Configure only in production.
const reply=(status:number,body:unknown)=>new Response(JSON.stringify(body),{status,headers:{"Content-Type":"application/json","Cache-Control":"no-store","X-Content-Type-Options":"nosniff"}});
const fields=["mode","as_of","initial_capital","cash","equity","net_pnl","return_pct","unrealized_pnl","gross_realized_pnl","fees","funding_pnl","execution_cost_vs_mid","gross_exposure","free_collateral","drawdown_pct","daily_pnl","positions","closed","wins","profit_factor","halted","daily_halt"];
const positionFields=["symbol","strategy","side","qty","entry","mark","stop","tp1","tp2","opened","expires"];
const project="https://tzdttlynhakorlvremwt.supabase.co";
const pick=(o:Record<string,unknown>,keys:string[])=>Object.fromEntries(keys.map(k=>[k,o[k]]));
async function authorized(req:Request,expected:string){
  const h=req.headers.get("Authorization")||"";
  if(!/^Bearer [A-Za-z0-9_-]{43,128}$/.test(h))return false;
  const hash=new Uint8Array(await crypto.subtle.digest("SHA-256",new TextEncoder().encode(h.slice(7))));
  const target=Uint8Array.from(expected.match(/../g)!,v=>parseInt(v,16));
  let mismatch=0;
  for(let i=0;i<32;i++)mismatch|=hash[i]^target[i];
  return mismatch===0;
}
Deno.serve(async req=>{
  if(req.method!=="GET")return reply(405,{error:"method_not_allowed"});
  if(new URL(req.url).search)return reply(400,{error:"query_not_supported"});
  const expected=Deno.env.get("VINCENT_PAPER_TOKEN_SHA256")||"";
  const base=Deno.env.get("SUPABASE_URL");
  const service=Deno.env.get("SUPABASE_SERVICE_ROLE_KEY");
  if(!/^[a-f0-9]{64}$/.test(expected)||base!==project||!service)return reply(503,{error:"unavailable"});
  if(!await authorized(req,expected))return reply(401,{error:"unauthorized"});
  try{
    const headers={apikey:service,Authorization:"Bearer "+service,Accept:"application/json"};
    const read=async(path:string)=>{
      const r=await fetch(project+"/rest/v1/"+path,{method:"GET",headers,redirect:"error",signal:AbortSignal.timeout(5000)});
      if(!r.ok)throw Error("read failed");
      return await r.json();
    };
    const books=await read("rupaiyya_institutional_paper_book?select=revision,snapshot,committed_at&id=eq.institutional-v1&limit=1");
    if(!Array.isArray(books)||books.length!==1)return reply(503,{error:"book_not_initialized"});
    const b=books[0],s=b.snapshot;
    if(s?.mode!=="PAPER_ONLY"||!Number.isSafeInteger(b.revision)||!Number.isFinite(s.as_of)||s.as_of>Date.now())throw Error("invalid snapshot");
    const ticks=await read("rupaiyya_institutional_paper_ticks?select=revision,snapshot&revision=lte."+b.revision+"&order=revision.desc&limit=100");
    if(!Array.isArray(ticks))throw Error("invalid history");
    const curve=ticks.reverse().map((x:Record<string,unknown>)=>pick(x.snapshot as Record<string,unknown>,["as_of","equity","drawdown_pct","gross_exposure"]));
    return reply(200,{schema_version:1,mode:"PAPER_ONLY",revision:b.revision,stale:Date.now()-s.as_of>900000,
      metrics:pick(s,fields),positions:Array.isArray(s.positions_detail)?s.positions_detail.map((p:Record<string,unknown>)=>pick(p,positionFields)):[],
      equity_curve:curve});
  }catch{return reply(503,{error:"unavailable"});}
});
