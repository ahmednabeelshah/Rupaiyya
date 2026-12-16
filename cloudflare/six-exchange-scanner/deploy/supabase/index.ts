import {fixtureLane} from "./canary-fixture.mjs";
Deno.serve(async(req:Request)=>{
 if(req.method!=="GET")return Response.json({error:"live lane locked: durable lease, scoped checkpoint and authentication required"},{status:423});
 const r=await fixtureLane("GATE");
 return Response.json({component:"supabase-lane",fixture:true,passed:r.scanned===1&&r.reconciled===1,receipt:r,publish_enabled:false,live_enabled:false},{headers:{"Cache-Control":"no-store"}});
});
