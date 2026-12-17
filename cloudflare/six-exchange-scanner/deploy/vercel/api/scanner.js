import {fixtureReport} from "../lib/canary-fixture.mjs";
export default async function handler(req,res){
 res.setHeader("Cache-Control","no-store");
 if(req.method!=="GET")return res.status(423).json({error:"live processing locked: authenticated receipt ingress not configured"});
 try{const r=await fixtureReport();return res.status(200).json({component:"vercel-strategy",...r});}catch{return res.status(500).json({error:"fixture failed",publish_enabled:false});}
}
