import {plan,ctx} from "./canary-fixture.mjs";
export default {async fetch(req){
 const url=new URL(req.url);
 if(req.method!=="GET"||url.pathname!=="/health")return Response.json({error:"live coordinator locked: shared lease and authenticated transport required"},{status:423});
 return Response.json({component:"cloudflare-coordinator",fixture:true,passed:plan.lanes.length===6&&plan.coordinator==="cloudflare",lanes:plan.lanes.length,bar:ctx.bar,live_enabled:false,publish_enabled:false},{headers:{"Cache-Control":"no-store"}});
}};
