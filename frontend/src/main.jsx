import React, {useEffect, useState} from "react";
import {createRoot} from "react-dom/client";
import {Network} from "./Network";
import "./style.css";

const money=n=>new Intl.NumberFormat("en-IN",{style:"currency",currency:"INR"}).format(n);
const number=(n,d=0)=>n==null?"—":Number(n).toLocaleString("en-IN",{maximumFractionDigits:d});
const clock=t=>new Date(t).toLocaleTimeString("en-IN",{hour12:false});
const phrase=s=>s.replaceAll("_"," ");
async function request(path,body){
  const res=await fetch("/api/"+path,body?{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(body)}:{});
  const data=await res.json();
  if(!res.ok)throw new Error(typeof data.detail==="string"?data.detail:"Check the submitted details");
  return data;
}
function useStream(watch){
  const [state,setState]=useState(null),[status,setStatus]=useState("Connecting");
  useEffect(()=>{
    let ws,timer,closed=false,delay=500;
    function connect(){
      if(closed)return;
      ws=new WebSocket(`${location.protocol==="https:"?"wss":"ws"}://${location.host}/api/ws/live?txn_id=${encodeURIComponent(watch||"")}`);
      ws.onmessage=e=>{const next=JSON.parse(e.data);if(next.type==="snapshot"){setState(next);setStatus("Live");delay=500;}
        else setStatus("Unavailable");};
      ws.onclose=()=>{if(!closed){setStatus("Reconnecting");timer=setTimeout(connect,delay);delay=Math.min(delay*2,8000);}};
      ws.onerror=()=>ws.close();
    }
    connect();return()=>{closed=true;clearTimeout(timer);ws?.close();};
  },[watch]);
  return [state,status];
}
function Badge({value}){return <span className={"badge "+value?.toLowerCase()}>{value}</span>;}
function Reasons({row}){return <ol className="reasons">{row.top_3_reasons.map(r=><li key={r.feature}>
  <span>{phrase(r.feature)}</span><b>{r.contribution>=0?"+":""}{number(r.contribution,3)}</b></li>)}</ol>;}
function Detail({row,onClose}){
  const [note,setNote]=useState("");
  useEffect(()=>setNote(""),[row.txn_id]);
  const review=async action=>{try{await request("feedback",{txn_id:row.txn_id,action});setNote("Feedback recorded");}catch(e){setNote(e.message);}};
  return <aside className="panel"><div className="section-head"><h2>Transaction detail</h2><button onClick={onClose}>Close</button></div>
    <p className="id">{row.txn_id}</p><h3>{money(row.amount)} <Badge value={row.decision}/></h3>
    <dl><dt>Payer</dt><dd>{row.payer_vpa}</dd><dt>Payee</dt><dd>{row.payee_vpa}</dd><dt>Fraud probability</dt><dd>{number(row.fraud_score*100,2)}%</dd>
    <dt>Model</dt><dd>{row.model_version}</dd><dt>Scoring latency</dt><dd>{number(row.inference_latency_ms,1)} ms</dd></dl>
    <h3>Top model contributions</h3><Reasons row={row}/>{row.triggered_rules?.length>0&&<p>Decision rules · {row.triggered_rules.map(phrase).join(", ")}</p>}<div className="tools"><button onClick={()=>review("confirm_fraud")}>Confirm fraud</button>
    <button onClick={()=>review("false_alarm")}>False alarm</button></div><p role="status">{note}</p></aside>;
}
function Payment({state,watch,setWatch,status}){
  const [catalog,setCatalog]=useState(null),[error,setError]=useState(""),[busy,setBusy]=useState(false);
  const [details,setDetails]=useState({payer_vpa:"",payee_vpa:"",amount:"",channel:"app"});
  useEffect(()=>{request("catalog").then(c=>{setCatalog(c);setDetails(v=>({...v,payer_vpa:c.payers[0],payee_vpa:c.payees[0]}));}).catch(e=>setError(e.message));},[]);
  const field=(k,v)=>setDetails(d=>({...d,[k]:v}));
  const done=state?.watched?.txn_id===watch?state.watched:state?.transactions.find(r=>r.txn_id===watch);
  const submit=async e=>{e.preventDefault();setBusy(true);setError("");
    try{const result=await request("payment",{...details,amount:Number(details.amount),request_id:crypto.randomUUID()});
      setWatch(result.txn_id);sessionStorage.setItem("fs-payment",result.txn_id);}
    catch(e){setError(e.message);}finally{setBusy(false);}};
  return <><header><small>CUSTOMER APPLICATION</small><h1>Send a payment</h1><p>Submit a synthetic UPI transfer for a live fraud decision.</p></header>
    <div className="columns"><form className="panel payment" onSubmit={submit}><h2>Transfer details</h2>
    <label>From account<select required value={details.payer_vpa} onChange={e=>field("payer_vpa",e.target.value)}>{catalog?.payers.map(p=><option key={p}>{p}</option>)}</select></label>
    <label>To merchant<select required value={details.payee_vpa} onChange={e=>field("payee_vpa",e.target.value)}>{catalog?.payees.map(p=><option key={p}>{p}</option>)}</select></label>
    <label>Amount in INR<input type="number" min=".01" max="10000000" step=".01" placeholder="0.00" required value={details.amount} onChange={e=>field("amount",e.target.value)}/></label>
    <label>Payment channel<select value={details.channel} onChange={e=>field("channel",e.target.value)}>{["app","QR","collect"].map(s=><option key={s}>{s}</option>)}</select></label>
    <button className="primary" disabled={busy||!catalog}>{busy?"Submitting…":"Submit payment"}</button><p role="alert">{error}</p></form>
    <section className="panel"><h2>Payment decision</h2>{done?<><p><Badge value={done.decision}/></p><h3>{money(done.amount)}</h3>
    <dl><dt>Fraud probability</dt><dd>{number(done.fraud_score*100,2)}%</dd><dt>Decision latency</dt><dd>{number(done.end_to_end_latency_ms)} ms</dd></dl>
    <Reasons row={done}/><p className="id">{done.txn_id}</p></>:<p>{watch?"Awaiting a scored decision for "+watch:"Your submitted transfer and its decision will appear here."}</p>}
    {status!=="Live"&&<small>{status} to the decision stream</small>}</section></div></>;
}
function Analyst({state,status}){
  const [tab,setTab]=useState("Transactions"),[query,setQuery]=useState(""),[filter,setFilter]=useState("ALL");
  const [selected,select]=useState(null),[notice,setNotice]=useState(""),[busy,setBusy]=useState(false);
  const m=state?.metrics, rows=(tab==="Alerts"?state?.alerts:state?.transactions)||[];
  const visible=rows.filter(r=>(filter==="ALL"||r.decision===filter)&&[r.txn_id,r.payer_vpa,r.payee_vpa].some(s=>s.toLowerCase().includes(query.toLowerCase())));
  const simulate=async()=>{setBusy(true);try{const r=await request("simulate/mule-ring",{});setNotice(`${r.receipts.length} transfers acknowledged for ${r.payer_vpa}`);}
    catch(e){setNotice(e.message);}finally{setBusy(false);}};
  return <><header><small>RISK OPERATIONS</small><div className="section-head"><h1>Fraud analyst console</h1>
    <button className="primary" disabled={busy} onClick={simulate}>Run mule-ring demo</button></div>
    <p>{notice||"Live transaction decisions and account activity"}</p></header>
    <div className="metrics">{[["Scored transactions",number(m?.total)],["Input rate",number(m?.events_per_second,2),"events/s"],["Kafka lag",number(m?.kafka_lag),"records"],
    ["End-to-end p95",number(m?.end_to_end_p95_ms,1),"ms"],["AI scoring p95",number(m?.ai_p95_ms,1),"ms"]].map(([key,value,unit])=><div className="metric" key={key}>
    <small>{key}</small><strong>{value}</strong><small>{unit}</small></div>)}</div>
    <div className="breakdown">{["APPROVE","HOLD","BLOCK"].map(k=><span key={k}><Badge value={k}/> {m?number(m.decisions[k]||0):"—"}</span>)}
    <span>Precision {number(m?.precision,3)} · Recall {number(m?.recall,3)} · F1 {number(m?.f1,3)}</span></div>
    <section className="panel"><div className="section-head"><div className="tabs">{["Transactions","Alerts"].map(t=><button aria-pressed={t===tab} onClick={()=>setTab(t)} key={t}>{t}</button>)}</div>
    <div className="tools"><input aria-label="Search transactions" placeholder="Search account or transaction" value={query} onChange={e=>setQuery(e.target.value)}/>
    <select aria-label="Filter decisions" value={filter} onChange={e=>setFilter(e.target.value)}>{["ALL","APPROVE","HOLD","BLOCK"].map(f=><option key={f}>{f}</option>)}</select></div></div>
    <div className="table-scroll"><table><thead><tr>{["Time","From","To","Amount","Risk","Decision"].map(k=><th key={k}>{k}</th>)}</tr></thead>
    <tbody>{visible.map(r=><tr key={r.txn_id} onClick={()=>select(r)}><td><button aria-label={"Inspect "+r.txn_id} onClick={()=>select(r)}>{clock(r.timestamp)}</button></td>
    <td>{r.payer_vpa}</td><td>{r.payee_vpa}</td><td>{money(r.amount)}</td><td>{number(r.fraud_score*100,1)}%</td><td><Badge value={r.decision}/></td></tr>)}</tbody></table></div>
    {!visible.length&&<p>{!state?status+" to the decision stream…":"No matching records."}</p>}</section>
    {selected&&<Detail row={selected} onClose={()=>select(null)}/>}<Network graph={state?.network}/></>;
}
function App(){
  const getPage=()=>location.pathname.startsWith("/payment")?"payment":"analyst";
  const [page,setPage]=useState(getPage),[watch,setWatch]=useState(()=>sessionStorage.getItem("fs-payment"));
  const [state,status]=useStream(page==="payment"?watch:null);
  useEffect(()=>{const back=()=>setPage(getPage());window.addEventListener("popstate",back);return()=>window.removeEventListener("popstate",back);},[]);
  const route=(e,p)=>{e.preventDefault();history.pushState({},"",p==="payment"?"/payment":"/analyst");setPage(p);};
  return <><nav><strong>FraudShield</strong><div><a aria-current={page==="analyst"?"page":undefined} href="/analyst" onClick={e=>route(e,"analyst")}>Analyst console</a>
  <a aria-current={page==="payment"?"page":undefined} href="/payment" onClick={e=>route(e,"payment")}>Customer payment</a></div>
  <span className={"connection "+(status==="Live"?"online":"")}>{status}</span></nav><article>{page==="analyst"?<Analyst state={state} status={status}/>:
  <Payment state={state} watch={watch} setWatch={setWatch} status={status}/>}</article></>;
}
createRoot(document.getElementById("root")).render(<App/>);
