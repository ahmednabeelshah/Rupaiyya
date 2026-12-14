// Research-only normalization; no closure asserted by this helper.
export const gateDecimalOptions=()=>({headers:{"X-Gate-Size-Decimal":"1"}});
const decimal=x=>typeof x==="string"&&/^(0|[1-9][0-9]*)(\.[0-9]+)?$/.test(x)&&Number.isFinite(Number(x));
export function kucoinObserved(raw,step=300000){
 const d=raw?.d;
 if(raw?.T!=="kline.FUTURES"||!d||typeof d.s!=="string"||d.i!=="5min"||typeof d.S!=="boolean"||!Number.isSafeInteger(d.O)||!Number.isSafeInteger(d.C)||d.O*1000%step||d.C-d.O!==step/1000||![d.o,d.h,d.l,d.c,d.v].every(decimal))return null;
 const [open,high,low,close,volume]=[d.o,d.h,d.l,d.c,d.v].map(Number);
 if(low<=0||low>Math.min(open,close)||high<Math.max(open,close))return null;
 return {native:d.s,flag:d.S,bar:{open_ms:d.O*1000,open,high,low,close,volume}};
}
export function compareFields(stream,rest){
 if(!rest)return {available:false,match:false};
 const fields={};let match=stream.open_ms===rest.open_ms;
 for(const k of ["open","high","low","close","volume"]){
  const a=stream[k],b=rest[k],equal=Number.isFinite(a)&&Number.isFinite(b)&&Math.abs(a-b)<=Math.max(Math.abs(b)*1e-9,1e-12);
  fields[k]={stream:a,rest:b,equal};match&&=equal;
 }
 return {available:true,match,fields};
}
