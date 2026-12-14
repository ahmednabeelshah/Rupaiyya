// Research-only native acquisition candidates. Never imported by ScannerDO.
const STEP=300000;
const integer=s=>typeof s==="string"&&/^(0|[1-9][0-9]*)$/.test(s);
const decimal=s=>typeof s==="string"&&/^(0|[1-9][0-9]*)(\.[0-9]+)?$/.test(s)&&Number.isFinite(Number(s))&&Number(s)>0;
export class OKXWindow {
  constructor(native,openMs){
    if(!/^[A-Z0-9]+-USDT-SWAP$/.test(native)||!Number.isSafeInteger(openMs)||openMs%STEP)throw Error("invalid window");
    this.native=native;this.openMs=openMs;this.last=null;this.lastTs=null;this.before=false;this.after=false;this.buy=0;this.sell=0;this.count=0;this.failed=null;
  }
  fail(reason){this.failed??=reason;return false;}
  ingest(raw){
    if(this.failed)return false;
    if(raw?.arg?.channel!=="trades"||raw.arg.instId!==this.native)return this.fail("unexpected_channel");
    if(!Array.isArray(raw.data)||!raw.data.length)return this.fail("empty_data");
    for(const row of raw.data){
      if(row?.instId!==this.native||!integer(row.tradeId)||!integer(row.count)||!integer(row.ts)||!decimal(row.sz)||!decimal(row.px)||!["buy","sell"].includes(row.side))return this.fail("invalid_trade");
      const last=BigInt(row.tradeId),count=BigInt(row.count),first=last-count+1n,ts=Number(row.ts);
      if(count<1n||first<0n||!Number.isSafeInteger(ts)||count>BigInt(Number.MAX_SAFE_INTEGER))return this.fail("invalid_range");
      if(this.last!==null&&(first!==this.last+1n||ts<this.lastTs))return this.fail("trade_gap_overlap_or_reorder");
      this.last=last;this.lastTs=ts;
      if(ts<this.openMs)this.before=true;
      else if(ts>=this.openMs+STEP)this.after=true;
      else {
        this[row.side]+=Number(row.sz);this.count+=Number(count);
        if(!Number.isFinite(this.buy+this.sell)||!Number.isSafeInteger(this.count))return this.fail("overflow");
      }
    }
    return true;
  }
  reconcile(bar){
    if(this.failed||!this.before||!this.after||!bar||bar.open_ms!==this.openMs||!Number.isFinite(bar.volume)||bar.volume<=0||Math.abs(this.buy+this.sell-bar.volume)>bar.volume*1e-9)return null;
    return {open_ms:this.openMs,buy_volume:this.buy,sell_volume:this.sell,trade_count:this.count};
  }
  diagnostic(){return {before:this.before,after:this.after,buy:this.buy,sell:this.sell,count:this.count,failed:this.failed};}
}
// KuCoin Pro candidate only. S is observed as true in the official futures
// example; do not equate it with a final candle without independent REST parity.
export function kucoinProCandidate(raw,native,openMs,now){
  const d=raw?.d;
  if(raw?.T!=="kline.FUTURES"||d?.s!==native||d?.i!=="5min"||d.S!==true||
     !Number.isSafeInteger(openMs)||openMs%STEP||d.O!==openMs/1000||d.C!==(openMs+STEP)/1000||now<openMs+STEP)return null;
  const values=[d.o,d.h,d.l,d.c,d.v];
  if(!values.every(decimal))return null;
  const [open,high,low,close,volume]=values.map(Number);
  if(low>Math.min(open,close)||high<Math.max(open,close))return null;
  return {open_ms:openMs,open,high,low,close,volume};
}
