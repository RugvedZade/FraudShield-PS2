import React, {useEffect, useRef, useState} from "react";

export function Network({graph}) {
  const canvas = useRef(null), targets = useRef([]), drag = useRef(null);
  const [camera,setCamera] = useState({x:0,y:0,k:1});
  const [selected,select] = useState(null);
  const [width,setWidth] = useState(640);
  useEffect(() => {
    const observer = new ResizeObserver(([entry]) => setWidth(entry.contentRect.width));
    observer.observe(canvas.current.parentElement);
    return () => observer.disconnect();
  },[]);
  useEffect(() => {
    const el=canvas.current, h=310, ratio=window.devicePixelRatio || 1;
    el.width=width*ratio; el.height=h*ratio;
    const ctx=el.getContext("2d");
    ctx.scale(ratio,ratio); ctx.clearRect(0,0,width,h);
    const nodes=[...(graph?.nodes || [])].sort((a,b)=>Number(b.suspicious)-Number(a.suspicious) || b.fan_out-a.fan_out);
    const hub=nodes[0];
    const edges=graph?.edges || [];
    const neighbors=new Set(edges.filter(e=>e.source===hub?.id || e.target===hub?.id).flatMap(e=>[e.source,e.target]));
    const visible=[hub,...nodes.slice(1).sort((a,b)=>Number(neighbors.has(b.id))-Number(neighbors.has(a.id)))].filter(Boolean).slice(0,50);
    const points=new Map();
    visible.forEach((n,i)=>{
      const ring=i>24?2:1, count=ring===2?visible.length-25:Math.min(24,visible.length-1);
      const angle=2*Math.PI*(ring===2?i-25:i-1)/Math.max(count,1);
      const dx=i?Math.cos(angle)*(ring===2?.45:.31)*width:0,dy=i?Math.sin(angle)*(ring===2?130:92):0;
      points.set(n.id,{...n,x:width/2+camera.x+dx*camera.k,y:h/2+camera.y+dy*camera.k});
    });
    for(const edge of edges){
      const a=points.get(edge.source),b=points.get(edge.target); if(!a||!b) continue;
      ctx.strokeStyle=a.suspicious||b.suspicious?"#be845d":"#36556c";ctx.lineWidth=1;
      ctx.beginPath();ctx.moveTo(a.x,a.y);ctx.lineTo(b.x,b.y);ctx.stroke();
      const angle=Math.atan2(b.y-a.y,b.x-a.x), x=b.x-8*Math.cos(angle),y=b.y-8*Math.sin(angle);
      ctx.beginPath();ctx.moveTo(x-5*Math.cos(angle-.5),y-5*Math.sin(angle-.5));ctx.lineTo(x,y);
      ctx.lineTo(x-5*Math.cos(angle+.5),y-5*Math.sin(angle+.5));ctx.stroke();
    }
    targets.current=[...points.values()];
    targets.current.forEach(n=>{
      ctx.fillStyle=n.suspicious?"#ffae75":n.fan_out?"#48c6be":"#83aace";ctx.beginPath();
      ctx.arc(n.x,n.y,n.suspicious?7:4,0,Math.PI*2);ctx.fill();
      if(n.id===selected || n.id===hub?.id){ctx.fillStyle="#fff";ctx.font="12px sans-serif";ctx.fillText(n.id, n.x+10,n.y-8);}
    });
  },[graph,width,camera,selected]);
  const info=graph?.nodes.find(n=>n.id===selected);
  const zoom = delta=>setCamera(c=>({...c,k:Math.min(4,Math.max(.5,c.k*delta))}));
  return <section className="panel graph"><div className="section-head"><div><h2>Account network</h2>
    <small>{graph?.nodes.length ?? "—"} accounts · {graph?.edges.length ?? "—"} directed connections</small></div>
    <div className="tools"><button aria-label="Zoom out" onClick={()=>zoom(.8)}>−</button>
    <button aria-label="Zoom in" onClick={()=>zoom(1.25)}>+</button>
    <button onClick={()=>setCamera({x:0,y:0,k:1})}>Reset</button></div></div>
    <canvas ref={canvas} aria-label="Payer to payee graph, drag to pan and click an account" onPointerDown={e=>{
      drag.current={x:e.clientX,y:e.clientY,moved:false};e.currentTarget.setPointerCapture(e.pointerId);
    }} onPointerMove={e=>{if(!drag.current)return;const dx=e.clientX-drag.current.x,dy=e.clientY-drag.current.y;
      if(Math.abs(dx)+Math.abs(dy)>1)drag.current.moved=true;
      setCamera(c=>({...c,x:c.x+dx,y:c.y+dy}));drag.current.x=e.clientX;drag.current.y=e.clientY;
    }} onPointerUp={e=>{if(drag.current && !drag.current.moved){const r=e.currentTarget.getBoundingClientRect();
      const p=targets.current.find(n=>Math.hypot(n.x-e.clientX+r.left,n.y-e.clientY+r.top)<12);select(p?.id || null);} drag.current=null;}}/>
    <small>{info ? `${info.id} · ${info.fan_in} incoming · ${info.fan_out} outgoing` :
      "Drag to pan · Select an account · Amber marks high fan-in or fan-out"}</small></section>;
}
