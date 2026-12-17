// One preselected symbol per venue; independent OHLCV parity is mandatory.
export const SUBSCRIPTION_LEAD_MS=3000;
export const HTTP_PER_VENUE=4;
export function subscriptionWait(exchange,closeAt,now){
 return exchange==="OKX"?Math.max(0,closeAt-SUBSCRIPTION_LEAD_MS-now):0;
}
export function directionalParity(bar,direction){
 const valid=!!bar&&!!direction&&Number.isSafeInteger(bar.open_ms)&&direction.open_ms===bar.open_ms&&
 Number.isFinite(bar.volume)&&bar.volume>=0&&["buy_volume","sell_volume"].every(k=>Number.isFinite(direction[k])&&direction[k]>=0);
 const total=valid?direction.buy_volume+direction.sell_volume:null;
 const match=valid&&Number.isFinite(total)&&Math.abs(total-bar.volume)<=Math.max(bar.volume*1e-9,1e-12);
 return {match,nonzero_verified:match&&bar.volume>0,volume:bar?.volume??null,buy_volume:valid?direction.buy_volume:null,sell_volume:valid?direction.sell_volume:null,total,source:valid?direction.source??null:null};
}
