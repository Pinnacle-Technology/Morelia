(() => {
  const svg=document.getElementById('graph'),viewport=document.getElementById('viewport'),inspector=document.getElementById('inspector');
  const NS='http://www.w3.org/2000/svg';
  const palette={api:['#2675a8','#e7f2fa'],host:['#8054ac','#f2ebfa'],watchdog:['#2b8061','#e6f4ee'],worker:['#ad6a17','#fff2dd'],writer:['#ac4e78','#fbeaf2'],manager:['#087d89','#e0f5f5']};
  const edgeColors={call:'#345f85',data:'#087d89',report:'#98558f',lifecycle:'#a25620',ownership:'#74838c',inheritance:'#74838c',hypothesis:'#a76c10'};
  const opened=new Set();
  const scenario={streams:[{device:'Pod8206HR',sinks:['csv']}],persistence:false};
  const walkthrough={active:false,playing:false,step:-1,timer:null,phase:null,tour:'lifecycle',steps:[],revealed:new Set(),current:new Set(),complete:false,transitioning:false};
  const walkthroughVisible=id=>!walkthrough.active||walkthrough.revealed.has(id);
  const walkthroughViews=new Map();
  let planningWalkthrough=false;
  let phase,phaseKey,index,boxes,processBoxes,obstacles,bounds,world,selected,selectedEdge,drag,labels=[],routePoints=[],routedSegments=[];
  let camera={x:0,y:0,k:1},storageFocused=false;
  const html=(tag,cls,text)=>{const e=document.createElement(tag);if(cls)e.className=cls;if(text!==undefined)e.textContent=text;return e;};
  const s=(tag,attrs={},text)=>{const e=document.createElementNS(NS,tag);Object.entries(attrs).forEach(([k,v])=>e.setAttribute(k,v));if(text!==undefined)e.textContent=text;return e;};
  function lines(value,max=29){
    const rows=[];let row='';
    for(const word of value.replace(/([_./])/g,'$1\u200b').split(/\s|\u200b/)){
      if(!word)continue;if(row.length+word.length>max&&row){rows.push(row.trim());row='';}
      row+=word+(/[_./]$/.test(word)?'':' ');
    }
    if(row)rows.push(row.trim());return rows;
  }
  function textLines(parent,value,x,y,cls,max=29,step=21){
    const t=s('text',{x,y,class:cls});lines(value,max).forEach((line,i)=>t.append(s('tspan',{x,dy:i?step:0},line)));parent.append(t);
  }
  function register(node,parents=[],process=null,thread=null){
    if(node.hue!==undefined)palette[node.color]=[`hsl(${node.hue} 48% 35%)`,`hsl(${node.hue} 55% 94%)`];
    if(node.kind==='process')process=node.id;if(node.kind==='thread')thread=node.id;
    index.set(node.id,{node,parents,process,thread});
    (node.children||[]).forEach(child=>register(child,[...parents,node.id],process,thread));
  }
  function inlineFunction(node){return node.kind==='thread'&&node.children?.length===1&&node.children[0].kind==='function'&&!node.children[0].children?.length?node.children[0]:null;}
  function expandable(node){return Boolean(node.children?.length)&&!inlineFunction(node);}
  function openPanel(){inspector.hidden=false;document.getElementById('panel-toggle').textContent='Hide details';document.getElementById('panel-toggle').setAttribute('aria-expanded','true');}
  function sources(parent,refs){
    if(!refs?.length)return;parent.append(html('h3','','Source evidence'));
    refs.forEach(([path,line])=>{const a=html('a','source-link',`${path.split('/').pop()}:${line}`);a.href=`../../${path}#L${line}`;a.target='_blank';a.rel='noopener';a.title=path;parent.append(a);});
  }
  function schemaDetails(node,selectedTables=null){
    const modelTables={'session-model':'sessions','session-final':'sessions','session-final-request':'sessions','experiment-model':'experiments','manifest-model':'runtime_manifests'};
    const tables=(window.lifecycleSchemas||[]).filter(t=>selectedTables?selectedTables.includes(t.table):t.store===node.id||t.table===modelTables[node.id]);
    if(!tables.length)return;
    inspector.append(html('h3','','Data models and examples'),html('p','','Illustrative field values, not live data. JSON excerpts are labeled. A write may update only some fields.'));
    const primary=['sessions','experiments','device_configs','runtime_manifests','operations','runtime_ownerships','backend_events','output_files'];
    tables.sort((a,b)=>(primary.includes(a.table)?primary.indexOf(a.table):99)-(primary.includes(b.table)?primary.indexOf(b.table):99));
    for(const table of tables){
      const details=html('details','schema-model');details.append(html('summary','',`${table.model} · ${table.table} (${table.fields.length})`));
      const examples=html('table','field-examples'),head=html('thead'),headRow=html('tr');headRow.append(html('th','','Field'),html('th','','Example value'));head.append(headRow);examples.append(head);const body=html('tbody');examples.append(body);
      const technical=html('details','schema-technical');technical.append(html('summary','','Types and constraints'));
      const list=html('dl','schema-fields');
      for(const field of table.fields){
        const example=window.schemaExample(table,field),row=html('tr'),key=html('th','',field.name);key.scope='row';
        const valueCell=html('td'),display=typeof example.value==='string'?example.value:JSON.stringify(example.value,null,2);
        valueCell.append(html('code','',display));if(example.note)valueCell.append(html('small','',example.note));row.append(key,valueCell);body.append(row);
        list.append(html('dt','',field.name));
        const flags=[field.type,field.primaryKey?'PRIMARY KEY':null,field.nullable===undefined?null:field.nullable?'nullable':'NOT NULL',field.unique?'UNIQUE':null,field.references?`FK → ${field.references}`:null].filter(Boolean);
        const value=html('dd','',flags.join(' · '));
        for(const key of ['default','server_default','onupdate'])if(field[key]!==undefined)value.append(html('div','',`${key}: ${field[key]}`));
        list.append(value);
      }
      technical.append(list);details.append(examples,technical);
      if(table.constraints.length){const constraints=html('details');constraints.append(html('summary','','Table constraints'));table.constraints.forEach(c=>constraints.append(html('pre','',c)));technical.append(constraints);}
      sources(details,[table.source]);inspector.append(details);
    }
  }
  function jumpButton(parent,id,label){const b=html('button','detail-link',label||index.get(id).node.name);b.addEventListener('click',()=>reveal(id));parent.append(b);}
  function edgeLabel(edge,scoped=false){return edge.order&&(!scoped||visibleEndpoint(edge.from)===edge.from)?`${edge.order.step} · ${edge.label}`:edge.label;}
  function sequenceDetails(node){
    if(!node.sequence)return;
    inspector.append(html('h3','','Ordered actions in this caller'),html('p','',node.sequence.description));
    const focus=html('button','detail-link','Focus these actions in the graph');focus.addEventListener('click',()=>{node.sequence.edges.forEach(id=>{const edge=phase.connections.find(e=>e.id===id);index.get(edge.to).parents.forEach(p=>opened.add(p));});render();focusNode(node.id);});inspector.append(focus);
    const list=html('ol','sequence-list');
    node.sequence.edges.forEach(id=>{const edge=phase.connections.find(e=>e.id===id),item=html('li');const button=html('button','detail-link',edge.label);button.addEventListener('click',()=>edgeDetails([edge]));item.append(button);if(edge.condition)item.append(html('p','condition',edge.condition));list.append(item);});
    inspector.append(list);
  }
  function markSelected(){svg.querySelectorAll('[data-node]').forEach(e=>e.classList.toggle('selected',e.dataset.node===selected||e.dataset.function===selected));svg.querySelectorAll('[data-edge-ids]').forEach(e=>e.classList.toggle('selected-edge',Boolean(selectedEdge&&e.dataset.edgeIds.split(' ').includes(selectedEdge))));}
  function traceNode(id){
    const entry=index.get(id),inside=endpoint=>endpoint===id||index.get(endpoint).parents.includes(id);
    const edgeIds=new Set(entry?phase.connections.filter(e=>inside(e.from)||inside(e.to)).map(e=>e.id):[]);
    svg.querySelectorAll('[data-edge-ids]').forEach(e=>{
      const active=Boolean(entry)&&e.dataset.edgeIds.split(' ').some(key=>edgeIds.has(key));
      e.classList.toggle('trace-active',active);e.classList.toggle('trace-muted',Boolean(entry)&&!active);
    });
  }
  function nodeDetails(node){
    pauseWalkthrough();
    storageFocused=false;
    selected=node.id;selectedEdge=null;markSelected();const entry=index.get(node.id);
    const context=[entry.process,entry.thread].filter(id=>id&&id!==node.id).map(id=>index.get(id).node.name).join(' / ');
    inspector.replaceChildren(html('div','detail-type',node.dataRole?'DATA MODEL':node.kind.toUpperCase()),html('h2','',node.name));
    if(context)inspector.append(html('p','location',context));
    inspector.append(html('p','',node.description||''));
    if(node.storage){
      for(const [label,value] of [['Format',node.storage.format],['Location',node.storage.location],['What is saved',node.storage.contents],['Lifetime',node.storage.lifetime]])if(value)inspector.append(html('h3','',label),html('p',label==='Location'?'storage-location':'',value));
      if(node.storage.tables?.length){inspector.append(html('h3','','Tables'));const list=html('ul');node.storage.tables.forEach(value=>list.append(html('li','',value)));inspector.append(list);}
    }
    schemaDetails(node);
    if(node.condition)inspector.append(html('p','condition',`Conditional: ${node.condition}`));
    if(node.instance)inspector.append(html('p','location',`Shared object: ${node.instance}`));
    if(node.note)inspector.append(html('h3','','Reading this node'),html('p','',node.note));
    sequenceDetails(node);
    if(node.methods?.length){inspector.append(html('h3','','Operations'));const ul=html('ul');node.methods.forEach(m=>ul.append(html('li','',m)));inspector.append(ul);}
    if(expandable(node)){const b=html('button','detail-link',opened.has(node.id)?'Collapse contents':'Reveal contents');b.addEventListener('click',()=>activate(node));inspector.append(b);}
    const isBoundary=node.kind==='process'||node.kind==='thread';
    const inside=id=>id===node.id||index.get(id).parents.includes(node.id);
    const related=phase.connections.filter(e=>isBoundary?inside(e.from)!==inside(e.to):e.from===node.id||e.to===node.id);
    related.sort((a,b)=>(a.from===node.id&&a.order?a.order.step:Infinity)-(b.from===node.id&&b.order?b.order.step:Infinity));
    if(related.length){inspector.append(html('h3','',`${related.length} connections`));related.forEach(edge=>{const b=html('button','detail-link',`${inside(edge.from)?'→':'←'} ${edgeLabel(edge)}`);b.addEventListener('click',()=>edgeDetails([edge]));inspector.append(b);});}
    sources(inspector,node.sources);openPanel();
  }
  function edgeDetails(edges){
    pauseWalkthrough();
    selected=null;selectedEdge=edges[0].id;markSelected();
    inspector.replaceChildren(html('div','detail-type','CONNECTION'),html('h2','',edges.length>1?`${edges.length} relationships`:edges[0].label));
    edges.forEach(edge=>{
      inspector.append(html('h3','',`${edge.kind} · ${edgeLabel(edge)}`));
      if(edge.order){const caller=index.get(edge.from).node;inspector.append(html('p','sequence-context',`Action ${edge.order.step} of ${caller.sequence.edges.length} in ${caller.name}. Numbers apply only to this caller.`));jumpButton(inspector,edge.from,'Show caller and ordered actions');}
      if(edge.description)inspector.append(html('p','',edge.description));
      if(edge.condition)inspector.append(html('p','condition',`Conditional: ${edge.condition}`));
      if(edge.models?.length)schemaDetails({},edge.models);
      jumpButton(inspector,edge.from,`From: ${index.get(edge.from).node.name}`);
      jumpButton(inspector,edge.to,`To: ${index.get(edge.to).node.name}`);
      const b=html('button','detail-link','Reveal both endpoints');b.addEventListener('click',()=>{[edge.from,edge.to].forEach(id=>index.get(id).parents.forEach(p=>opened.add(p)));render();edgeDetails(edges);focusPair(boxes.get(visibleEndpoint(edge.from)),boxes.get(visibleEndpoint(edge.to)));});inspector.append(b);
      sources(inspector,edge.sources);
    });openPanel();
  }
  function reveal(id){const e=index.get(id);e.parents.forEach(p=>opened.add(p));render();nodeDetails(e.node);focusNode(id);}
  function activate(node){
    if(walkthrough.active)pauseWalkthrough();
    if(inlineFunction(node)){nodeDetails(inlineFunction(node));focusBox(boxes.get(node.id));return;}
    if(expandable(node)&&!walkthrough.active){if(opened.has(node.id))opened.delete(node.id);else opened.add(node.id);render();}
    nodeDetails(node);focusNode(node.id);
    const target=svg.querySelector(`[data-node="${node.id}"]`);target?.focus({preventScroll:true});
  }
  function clickable(g,node){
    g.setAttribute('role','button');g.setAttribute('tabindex','0');g.setAttribute('aria-label',`${node.kind}: ${node.name}`);g.dataset.node=node.id;
    if(expandable(node))g.setAttribute('aria-expanded',String(opened.has(node.id)));
    g.addEventListener('click',()=>activate(node));g.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();activate(node);}});
    g.addEventListener('mouseenter',()=>traceNode(node.id));g.addEventListener('mouseleave',()=>traceNode(null));
    g.addEventListener('focus',()=>traceNode(node.id));g.addEventListener('blur',()=>traceNode(null));
    g.addEventListener('focus',()=>{const b=boxes.get(node.id);if(!b)return;const x=b.x*camera.k+camera.x,y=b.y*camera.k+camera.y;if(x<0||y<0||x>availableWidth()-60||y>viewport.clientHeight-60)focusBox(b);});
  }
  function cardHeight(node){return Math.max(86,54+lines(node.name,28).length*24+(node.condition?24:0))+(node.sequence?22:0)+(node.allocations?340:0);}
  function processTop(){return Math.max(240,20+Math.max(0,...(phase.externals||[]).map(cardHeight))+64);}
  function connectedLayout(items,flow=true){
    const count=items.length;if(!count)return{items,w:540,h:140};
    const ids=new Map(items.map((item,i)=>[item.node.id,i]));
    const endpoint=id=>[id,...index.get(id).parents.slice().reverse()].find(key=>ids.has(key));
    const links=new Map(),directed=[];
    phase.connections.forEach(edge=>{
      const a=ids.get(endpoint(edge.from)),b=ids.get(endpoint(edge.to));
      if(a===undefined||b===undefined||a===b)return;
      const key=[Math.min(a,b),Math.max(a,b)].join(':');
      if(!links.has(key))links.set(key,{a,b,weight:0});
      links.get(key).weight+=['ownership','inheritance'].includes(edge.kind)?.4:1;
      if(edge.kind!=='report'&&edge.kind!=='inheritance')directed.push({a,b,weight:edge.kind==='ownership'?.35:1});
    });
    const distance=Array.from({length:count},(_,i)=>Array.from({length:count},(_,j)=>i===j?0:Infinity));
    links.forEach(({a,b})=>{distance[a][b]=distance[b][a]=1;});
    for(let k=0;k<count;k++)for(let i=0;i<count;i++)for(let j=0;j<count;j++)distance[i][j]=Math.min(distance[i][j],distance[i][k]+distance[k][j]);
    let points=items.map((item,i)=>({...item,w:320,h:cardHeight(item.node)+(item.parent?22:0),x:Math.cos(i*2.39996)*Math.sqrt(i+1),y:Math.sin(i*2.39996)*Math.sqrt(i+1)}));
    // Graph distance keeps branches together; rectangle clearance leaves room for their labels.
    for(let iteration=0;iteration<360;iteration++){
      const delta=points.map(()=>({x:0,y:0}));
      for(let i=0;i<count;i++)for(let j=i+1;j<count;j++){
        const a=points[i],b=points[j],dx=b.x-a.x,dy=b.y-a.y,len=Math.hypot(dx,dy)||.01;
        const d=distance[i][j],target=Number.isFinite(d)?1.35*Math.pow(d,.85):Math.sqrt(count)*1.7;
        const strength=Number.isFinite(d)?.06/(d*d):.006;
        const force=(len-target)*strength,fx=dx/len*force,fy=dy/len*force;
        delta[i].x+=fx;delta[i].y+=fy;delta[j].x-=fx;delta[j].y-=fy;
        const overlapX=(a.w+b.w)/2/390+.32-Math.abs(dx),overlapY=(a.h+b.h)/2/240+.45-Math.abs(dy);
        if(overlapX>0&&overlapY>0){
          if(overlapX<overlapY){const push=(dx>=0?1:-1)*overlapX*.35;delta[i].x-=push;delta[j].x+=push;}
          else{const push=(dy>=0?1:-1)*overlapY*.35;delta[i].y-=push;delta[j].y+=push;}
        }
      }
      links.forEach(({a,b,weight})=>{const push=Math.max(0,.55-(points[b].x-points[a].x))*.009*Math.min(weight,3);delta[a].x-=push;delta[b].x+=push;});
      points.forEach((p,i)=>{p.x+=Math.max(-.25,Math.min(.25,delta[i].x));p.y+=Math.max(-.25,Math.min(.25,delta[i].y));});
    }
    const localEdges=[...links.values()];
    const turn=(a,b,c)=>(b.x-a.x)*(c.y-a.y)-(b.y-a.y)*(c.x-a.x);
    function arrangementCost(){
      let cost=0;
      localEdges.forEach((edge,i)=>{
        const a=points[edge.a],b=points[edge.b];
        cost+=Math.hypot(b.x-a.x,b.y-a.y)*.16+Math.max(0,a.x-b.x)*.06;
        for(let j=i+1;j<localEdges.length;j++){
          const other=localEdges[j];if(edge.a===other.a||edge.a===other.b||edge.b===other.a||edge.b===other.b)continue;
          const c=points[other.a],d=points[other.b];
          if(turn(a,b,c)*turn(a,b,d)<0&&turn(c,d,a)*turn(c,d,b)<0)cost+=3;
        }
      });return cost;
    }
    // Swap branch positions when this removes crossings or shortens their connections.
    let best=arrangementCost();
    for(let pass=0;pass<6;pass++){
      let improved=false;
      for(let i=0;i<count;i++)for(let j=i+1;j<count;j++){
        const a=points[i],b=points[j];[a.x,b.x]=[b.x,a.x];[a.y,b.y]=[b.y,a.y];
        const cost=arrangementCost();
        if(cost<best-.001){best=cost;improved=true;}
        else{[a.x,b.x]=[b.x,a.x];[a.y,b.y]=[b.y,a.y];}
      }
      if(!improved)break;
    }
    points.forEach(p=>{p.x*=390;p.y*=240;});
    // Resolve any remaining rectangle collisions after the spring layout settles.
    for(let pass=0;pass<120;pass++){
      let moved=false;
      for(let i=0;i<count;i++)for(let j=i+1;j<count;j++){
        const a=points[i],b=points[j],dx=b.x-a.x,dy=b.y-a.y,ox=(a.w+b.w)/2+72-Math.abs(dx),oy=(a.h+b.h)/2+56-Math.abs(dy);
        if(ox<=0||oy<=0)continue;moved=true;
        if(ox<oy){const shift=(dx>=0?1:-1)*(ox+.1)/2;a.x-=shift;b.x+=shift;}
        else{const shift=(dy>=0?1:-1)*(oy+.1)/2;a.y-=shift;b.y+=shift;}
      }
      if(!moved)break;
    }
    const remaining=new Set(points.map((_,i)=>i)),flowOrder=[];
    while(remaining.size){
      const candidates=[...remaining].map(i=>({i,incoming:directed.filter(e=>e.b===i&&remaining.has(e.a)).reduce((n,e)=>n+e.weight,0),outgoing:directed.filter(e=>e.a===i&&remaining.has(e.b)).reduce((n,e)=>n+e.weight,0)}));
      candidates.sort((a,b)=>Number(a.incoming>0)-Number(b.incoming>0)||(b.outgoing-b.incoming)-(a.outgoing-a.incoming)||points[a.i].node.id.localeCompare(points[b.i].node.id));
      const next=candidates[0].i;remaining.delete(next);flowOrder.push(next);
    }
    const position=new Map(flowOrder.map((id,i)=>[id,i]));
    const forward=directed.filter(e=>position.get(e.a)<position.get(e.b));
    const ranks=points.map(()=>0);
    flowOrder.forEach(i=>forward.filter(e=>e.a===i).forEach(e=>{ranks[e.b]=Math.max(ranks[e.b],ranks[i]+1);}));
    function alignedCost(){
      let cost=0;
      localEdges.forEach((edge,i)=>{
        const a=points[edge.a],b=points[edge.b];
        cost+=(Math.abs(a.x-b.x)+Math.abs(a.y-b.y))/500;
        if(Math.abs(a.x-b.x)>1&&Math.abs(a.y-b.y)>1)cost+=.8;
        for(let j=0;j<count;j++){
          if(j===edge.a||j===edge.b)continue;const q=points[j];
          if(Math.abs(a.y-b.y)<1&&Math.abs(a.y-q.y)<q.h/2+15&&q.x>Math.min(a.x,b.x)&&q.x<Math.max(a.x,b.x))cost+=12;
          if(Math.abs(a.x-b.x)<1&&Math.abs(a.x-q.x)<q.w/2+15&&q.y>Math.min(a.y,b.y)&&q.y<Math.max(a.y,b.y))cost+=12;
        }
        for(let j=i+1;j<localEdges.length;j++){
          const other=localEdges[j];if(edge.a===other.a||edge.a===other.b||edge.b===other.a||edge.b===other.b)continue;
          const c=points[other.a],d=points[other.b];
          if(turn(a,b,c)*turn(a,b,d)<0&&turn(c,d,a)*turn(c,d,b)<0)cost+=14;
        }
      });
      if(flow)forward.forEach(({a,b,weight})=>{cost+=Math.max(0,points[a].x+180-points[b].x)/180*weight*2;});
      return cost;
    }
    const freeform=points,freeformCost=alignedCost();
    const layers=Array.from({length:Math.max(...ranks)+1},()=>[]);ranks.forEach((rank,i)=>layers[rank].push(i));
    const rowPositions=new Map();layers.forEach(layer=>layer.forEach((id,i)=>rowPositions.set(id,i)));
    for(let pass=0;pass<8;pass++){
      const sweep=pass%2?layers.slice().reverse():layers;
      for(const layer of sweep){
        const average=id=>{const peers=forward.filter(e=>pass%2?e.a===id:e.b===id).map(e=>rowPositions.get(pass%2?e.b:e.a));return peers.length?peers.reduce((n,p)=>n+p,0)/peers.length:rowPositions.get(id);};
        layer.sort((a,b)=>average(a)-average(b)||points[a].node.id.localeCompare(points[b].node.id));
        layer.forEach((id,i)=>rowPositions.set(id,i));
      }
    }
    points=freeform.map(p=>({...p}));
    layers.forEach((layer,rank)=>{let y=-layer.reduce((sum,id)=>sum+points[id].h+56,0)/2;layer.forEach(id=>{points[id].x=rank*392;points[id].y=y+points[id].h/2;y+=points[id].h+56;});});
    if(!planningWalkthrough&&(!flow||alignedCost()>freeformCost))points=freeform;
    const neighbors=points.map((_,i)=>localEdges.filter(e=>e.a===i||e.b===i).map(e=>e.a===i?e.b:e.a));
    const order=points.map((_,i)=>i).sort((a,b)=>neighbors[b].length-neighbors[a].length);
    let alignedBest=alignedCost();
    for(let pass=0;pass<4;pass++){
      let changed=false;
      for(const i of order){
        const p=points[i],old={x:p.x,y:p.y};let chosen=old;
        const candidates=neighbors[i].flatMap(j=>{const q=points[j],dx=(p.w+q.w)/2+72,dy=(p.h+q.h)/2+56;return[{x:q.x,y:old.y},{x:old.x,y:q.y},{x:q.x-dx,y:q.y},{x:q.x+dx,y:q.y},{x:q.x,y:q.y-dy},{x:q.x,y:q.y+dy}];});
        for(const candidate of candidates){
          if(planningWalkthrough&&candidate.x!==old.x)continue;
          p.x=candidate.x;p.y=candidate.y;
          if(points.some((q,j)=>i!==j&&Math.abs(p.x-q.x)<(p.w+q.w)/2+68&&Math.abs(p.y-q.y)<(p.h+q.h)/2+52))continue;
          const cost=alignedCost();if(cost<alignedBest-.01){alignedBest=cost;chosen=candidate;changed=true;}
        }
        p.x=chosen.x;p.y=chosen.y;
      }
      if(!changed)break;
    }
    const left=Math.min(...points.map(p=>p.x-p.w/2)),top=Math.min(...points.map(p=>p.y-p.h/2));
    points.forEach(p=>{p.x=p.x-p.w/2-left+24;p.y=p.y-p.h/2-top+104;});
    return{items:points,w:Math.max(400,...points.map(p=>p.x+p.w+24)),h:Math.max(...points.map(p=>p.y+p.h+24))};
  }
  function threadLayout(thread,flow=true){
    const inline=inlineFunction(thread);
    if(inline)return{node:thread,inline,w:Math.max(420,Math.min(700,(`${thread.name}: ${inline.name}`).length*10+32)),h:Math.max(112,58+lines(`${thread.name}: ${inline.name}`,65).length*21+(thread.condition?40:0)),items:[]};
    if(!opened.has(thread.id))return{node:thread,w:420,h:112,items:[]};
    const flat=[];function visit(node,parent){if(!walkthroughVisible(node.id))return;flat.push({node,parent});if(opened.has(node.id))(node.children||[]).forEach(c=>visit(c,node));}thread.children.forEach(n=>visit(n,null));
    return{node:thread,...connectedLayout(flat,flow)};
  }
  function processLayout(node,flow=true){
    if(!opened.has(node.id)||!node.children.some(n=>walkthroughVisible(n.id)))return{node,w:360,h:166,threads:[]};
    let threads=node.children.filter(t=>walkthroughVisible(t.id)).map(t=>threadLayout(t,flow));
    const threadIds=new Set(threads.map(t=>t.node.id));
    const local=phase.connections.filter(e=>index.get(e.from).process===node.id&&index.get(e.to).process===node.id&&index.get(e.from).thread!==index.get(e.to).thread&&threadIds.has(index.get(e.from).thread)&&threadIds.has(index.get(e.to).thread));
    const members=new Map();
    threads.forEach(t=>{
      members.set(t.node.id,{x:t.w/2,y:48});
      if(t.inline)members.set(t.inline.id,{x:t.w/2,y:t.h/2});
      t.items.forEach(i=>members.set(i.node.id,{x:i.x+i.w/2,y:i.y+i.h/2}));
    });
    const point=id=>members.get(visibleEndpoint(id))||members.get(index.get(id).thread);
    const cost=order=>{
      let y=0;const tops=new Map();order.forEach(t=>{tops.set(t.node.id,y);y+=t.h+32;});
      return local.reduce((sum,e)=>sum+Math.abs(tops.get(index.get(e.from).thread)+point(e.from).y-tops.get(index.get(e.to).thread)-point(e.to).y),0);
    };
    let best=cost(threads);
    for(let pass=0;pass<4;pass++){
      let changed=false;
      for(let i=1;i<threads.length;i++)for(let j=i+1;j<threads.length;j++){
        const candidate=threads.slice();[candidate[i],candidate[j]]=[candidate[j],candidate[i]];
        const next=cost(candidate);if(next<best-1){threads=candidate;best=next;changed=true;}
      }
      if(!changed)break;
    }
    let y=104;threads.forEach(t=>{t.x=20;t.y=y;y+=t.h+32;});
    if(planningWalkthrough){
      const byId=new Map(threads.map(t=>[t.node.id,t]));
      for(let pass=0;pass<4;pass++)for(const t of threads){
        const targets=local.flatMap(e=>{
          const from=index.get(e.from).thread,to=index.get(e.to).thread;
          if(from===t.node.id)return[byId.get(to).x+point(e.to).x-point(e.from).x];
          if(to===t.node.id)return[byId.get(from).x+point(e.from).x-point(e.to).x];
          return[];
        }).sort((a,b)=>a-b);
        if(targets.length)t.x=Math.max(20,targets[Math.floor(targets.length/2)]);
      }
    }
    return{node,w:Math.max(...threads.map(t=>t.x+t.w))+20,h:y-12,threads};
  }
  function placeProcesses(layouts){
    const local=new Map(),owners=new Map(layouts.map(l=>[l.node.id,l]));
    layouts.forEach(l=>{
      local.set(l.node.id,{x:l.w/2,y:l.h/2});
      l.threads.forEach(t=>{
        const center={x:t.x+t.w/2,y:t.y+t.h/2};local.set(t.node.id,center);if(t.inline)local.set(t.inline.id,center);
        t.items.forEach(i=>local.set(i.node.id,{x:t.x+i.x+i.w/2,y:t.y+i.y+i.h/2}));
      });
    });
    const unique=new Map();phase.connections.forEach(e=>{
      const from=visibleEndpoint(e.from),to=visibleEndpoint(e.to),a=index.get(from).process,b=index.get(to).process;
      if(!a||!b||a===b||!owners.has(a)||!owners.has(b)||!local.has(from)||!local.has(to))return;const key=`${from}>${to}:${e.kind}`;
      unique.set(key,{from,to,a:owners.get(a),b:owners.get(b),start:local.get(from),end:local.get(to)});
    });
    const links=[...unique.values()],position=(l,p)=>({x:l.x+p.x,y:l.y+p.y});
    const turn=(a,b,c)=>(b.x-a.x)*(c.y-a.y)-(b.y-a.y)*(c.x-a.x);
    const cost=()=>{
      const edges=links.map(e=>({...e,start:position(e.a,e.start),end:position(e.b,e.end)}));let total=0;
      edges.forEach((e,i)=>{total+=Math.abs(e.start.x-e.end.x)+Math.abs(e.start.y-e.end.y);for(const f of edges.slice(i+1)){
        if(e.from===f.from||e.from===f.to||e.to===f.from||e.to===f.to)continue;
        if(turn(e.start,e.end,f.start)*turn(e.start,e.end,f.end)<0&&turn(f.start,f.end,e.start)*turn(f.start,f.end,e.end)<0)total+=250;
      }});return total;
    };
    let best=cost();
    for(let pass=0;pass<5;pass++){
      let changed=false;
      for(const l of layouts){
        if(l.node.id==='api')continue;const old={x:l.x,y:l.y};let chosen=old;
        const neighbors=layouts.filter(q=>q!==l&&links.some(e=>(e.a===l&&e.b===q)||(e.b===l&&e.a===q)));
        const candidates=neighbors.flatMap(q=>{
          const matching=links.filter(e=>(e.a===l&&e.b===q)||(e.b===l&&e.a===q));
          const align=matching.map(e=>{const a=e.a===l?e.start:e.end,b=e.a===l?e.end:e.start;return{x:q.x+b.x-a.x,y:q.y+b.y-a.y};});
          const x=align.reduce((n,p)=>n+p.x,0)/align.length,y=align.reduce((n,p)=>n+p.y,0)/align.length;
          return[{x:old.x,y},{x,y:old.y},{x:q.x+q.w+220,y},{x:q.x-l.w-220,y},{x,y:q.y+q.h+200},{x,y:q.y-l.h-200}];
        });
        for(const p of candidates){
          l.x=Math.max(120,p.x);l.y=Math.max(processTop(),p.y);
          if(layouts.some(q=>q!==l&&l.x<q.x+q.w+160&&l.x+l.w+160>q.x&&l.y<q.y+q.h+140&&l.y+l.h+140>q.y))continue;
          const next=cost();if(next<best-1){best=next;chosen={x:l.x,y:l.y};changed=true;}
        }
        l.x=chosen.x;l.y=chosen.y;
      }
      if(!changed)break;
    }
  }
  function card(layer,node,b,color,parent){
    boxes.set(node.id,b);obstacles.push(b);const g=s('g',{class:'graph-node'});clickable(g,node);
    g.append(s('rect',{...rect(b),rx:10,fill:'#fff',stroke:color,'stroke-width':1.5}));
    g.append(s('text',{x:b.x+15,y:b.y+23,class:'node-kind',fill:color},node.memoryOnly?'MEMORY / IPC':node.dataRole?'DATA MODEL':node.kind.toUpperCase()));
    textLines(g,node.name,b.x+15,b.y+50,'node-name',28,24);
    if(node.allocations){
      const top=b.y+65+lines(node.name,28).length*24;
      g.append(s('text',{x:b.x+15,y:top,class:'allocation-time'},node.captureLabel));
      g.append(s('text',{x:b.x+15,y:top+28,class:'kernel-current-value'},node.baseline.rate));
      g.append(s('text',{x:b.x+15,y:top+50,class:'allocation-time'},node.baseline.description));
      g.append(s('text',{x:b.x+15,y:top+82,class:'kernel-current-value','data-kernel-value':''},'Awaiting event'));
      g.append(s('text',{x:b.x+15,y:top+104,class:'allocation-time','data-kernel-status':''},'Normal acquisition · baseline above'));
      node.allocations.forEach((event,i)=>{
        const row=s('g',{'data-allocation-event':event.id}),y=top+131+i*28;
        row.append(s('text',{x:b.x+15,y,class:'allocation-time'},`${event.time} · ${event.label}`));
        row.append(s('rect',{x:b.x+15,y:y+5,width:(b.w-30)*event.bytes/Math.max(...node.allocations.map(a=>a.bytes)),height:4,rx:2,fill:i===node.allocations.length-1?'#ba5c24':'#218777'}));
        g.append(row);
      });
      g.append(s('line',{x1:b.x+15,x2:b.x+b.w-15,y1:top+192,y2:top+192,stroke:'#ccd9dd'}));
      (node.allocationNotes||[]).forEach((note,i)=>g.append(s('text',{x:b.x+15,y:top+218+i*24,class:'allocation-time'},note)));
    }
    if(node.sequence)g.append(s('text',{x:b.x+15,y:b.y+54+lines(node.name,28).length*24,class:'sequence-badge',fill:color},`ORDERED ACTIONS  1 → ${node.sequence.edges.length}`));
    if(expandable(node))g.append(s('text',{x:b.x+b.w-15,y:b.y+24,class:'expand-icon','text-anchor':'end',fill:color},opened.has(node.id)?'−':'+'));
    if(parent)g.append(s('text',{x:b.x+15,y:b.y+b.h-15,class:'member-label'},`Within ${parent.name.slice(0,31)}`));
    else if(node.condition)textLines(g,'Conditional',b.x+15,b.y+b.h-18,'condition-label',30,17);
    g.append(s('title',{},node.description||node.name));layer.append(g);
  }
  function rect(b){return{x:b.x,y:b.y,width:b.w,height:b.h};}
  function drawStores(layers){
    const stores=(phase.stores||[]).filter(n=>walkthroughVisible(n.id));if(!stores.length)return;
    const occupied=[...processBoxes.values(),...(phase.externals||[]).map(n=>boxes.get(n.id)).filter(Boolean)];
    stores.forEach((node,i)=>{
      const cylinder=node.storage.type.toLowerCase().includes('database'),textOffset=cylinder?36:0;
      const w=340,h=84+lines(node.name,34).length*21+lines(node.storage.format,34).length*18+lines(node.storage.shortLocation,34).length*18+(cylinder?54:0);
      const peers=[...new Set(phase.connections.filter(e=>e.from===node.id||e.to===node.id).map(e=>visibleEndpoint(e.from===node.id?e.to:e.from)))].map(id=>boxes.get(id)).filter(Boolean);
      const centers=peers.map(b=>({x:b.x+b.w/2,y:b.y+b.h/2}));
      const median=values=>values.sort((a,b)=>a-b)[Math.floor(values.length/2)]||240;
      const target={x:median(centers.map(p=>p.x))-w/2,y:median(centers.map(p=>p.y))-h/2};
      const candidates=[target];
      for(const b of occupied){
        for(const y of [target.y,b.y,b.y+b.h-h])candidates.push({x:b.x-w-130,y},{x:b.x+b.w+130,y});
        for(const x of [target.x,b.x,b.x+b.w-w])candidates.push({x,y:b.y-h-130},{x,y:b.y+b.h+130});
      }
      const blocked=p=>occupied.some(b=>p.x<b.x+b.w+85&&p.x+w+85>b.x&&p.y<b.y+b.h+85&&p.y+h+85>b.y);
      const cost=p=>centers.reduce((sum,q)=>sum+Math.abs(q.x-p.x-w/2)+Math.abs(q.y-p.y-h/2),0);
      let best=null,score=Infinity;
      for(const candidate of candidates){const p={x:Math.max(30,candidate.x),y:Math.max(30,candidate.y)};if(blocked(p))continue;const value=cost(p);if(value<score){best=p;score=value;}}
      if(!best)best={x:120,y:Math.max(...occupied.map(b=>b.y+b.h))+140};
      const b={...best,w,h,cylinder};occupied.push(b);
      boxes.set(node.id,b);obstacles.push(b);const g=s('g',{class:'graph-node storage-node'});clickable(g,node);
      if(cylinder){
        g.classList.add('database-node');
        g.append(s('path',{d:`M ${b.x},${b.y+18} A ${w/2},18 0 0 1 ${b.x+w},${b.y+18} L ${b.x+w},${b.y+h-18} A ${w/2},18 0 0 1 ${b.x},${b.y+h-18} Z`,class:'storage-shape',fill:'#f9f7ef',stroke:'#867234','stroke-width':2}));
        g.append(s('ellipse',{cx:b.x+w/2,cy:b.y+18,rx:w/2,ry:18,class:'database-top',fill:'#ece4c9',stroke:'#867234','stroke-width':2}));
      }else g.append(s('rect',{...rect(b),rx:14,fill:'#f9f7ef',stroke:'#867234','stroke-width':2}));
      g.append(s('text',{x:b.x+18,y:b.y+24+textOffset,class:'node-kind',fill:'#756025'},node.storage.type.toUpperCase()));
      textLines(g,node.name,b.x+18,b.y+52+textOffset,'node-name',34,21);
      let y=b.y+62+textOffset+lines(node.name,34).length*21;
      for(const [cls,value] of [['storage-format',node.storage.format],['storage-path',node.storage.shortLocation]]){
        textLines(g,value,b.x+18,y,cls,34,18);y+=lines(value,34).length*18+10;
      }
      g.append(s('title',{},`${node.storage.format}\n${node.storage.location}`));layers.nodes.append(g);
    });
  }
  function drawProcess(layout,x,y,layers){
    const p=layout.node,[color,fill]=palette[p.color]||palette.manager,b={x,y,w:layout.w,h:layout.h};boxes.set(p.id,b);processBoxes.set(p.id,b);
    const open=opened.has(p.id)&&layout.threads.length>0,headerHeight=open?96:b.h;obstacles.push({...b,h:headerHeight});
    layers.background.append(s('rect',{...rect(b),rx:18,fill,stroke:color,'stroke-width':2.5,'data-boundary':p.id}));
    const header=s('g',{class:'process-header'});clickable(header,p);header.append(s('rect',{x,y,width:b.w,height:headerHeight,rx:16,fill:'transparent'}));
    header.append(s('text',{x:x+20,y:y+27,class:'boundary-kind',fill:color},'PROCESS'));
    textLines(header,p.name,x+20,y+55,'process-name',open?60:30,24);
    header.append(s('text',{x:x+b.w-20,y:y+30,class:'expand-icon','text-anchor':'end',fill:color},open?'−':'+'));
    if(open)header.append(s('text',{x:x+20,y:y+81,class:'process-summary',...(p.statusTimeline?{'data-process-status':p.id}:{})},p.statusTimeline?p.statusTimeline.at(-1).label:`${p.children.length} thread roles · select a thread to reveal components`));
    else textLines(header,p.subtitle||'',x+20,y+116,'process-summary',38,18);
    layers.nodes.append(header);
    layout.threads.forEach(t=>{
      const tb={x:x+t.x,y:y+t.y,w:t.w,h:t.h},isOpen=!t.inline&&opened.has(t.node.id);boxes.set(t.node.id,tb);if(t.inline)boxes.set(t.inline.id,tb);obstacles.push({...tb,h:isOpen?94:tb.h});
      layers.background.append(s('rect',{...rect(tb),rx:10,fill:'#ffffffaa',stroke:color,'stroke-opacity':.5,'stroke-dasharray':'6 4','data-boundary':t.node.id}));
      const g=s('g',{class:'thread-header'});clickable(g,t.node);g.append(s('rect',{x:tb.x,y:tb.y,width:tb.w,height:isOpen?94:tb.h,rx:10,fill:'transparent'}));
      g.append(s('text',{x:tb.x+16,y:tb.y+24,class:'boundary-kind',fill:color},t.inline?'THREAD · FUNCTION':'THREAD'));
      textLines(g,t.inline?`${t.node.name}: ${t.inline.name}`:t.node.name,tb.x+16,tb.y+49,'thread-name',65,21);
      if(t.inline){g.dataset.function=t.inline.id;g.setAttribute('aria-label',`thread: ${t.node.name}: ${t.inline.name}`);if(t.node.condition)textLines(g,`Conditional: ${t.node.condition}`,tb.x+16,tb.y+tb.h-25,'process-summary',85,17);}
      else{
        if(t.node.subtitle||t.node.condition)textLines(g,t.node.condition?`Conditional: ${t.node.condition}`:t.node.subtitle,tb.x+16,tb.y+78,'process-summary',85,17);
        g.append(s('text',{x:tb.x+tb.w-18,y:tb.y+27,class:'expand-icon','text-anchor':'end',fill:color},isOpen?'−':'+'));
      }layers.nodes.append(g);
      t.items.forEach(i=>card(layers.nodes,i.node,{x:tb.x+i.x,y:tb.y+i.y,w:i.w,h:i.h},color,i.parent));
    });
  }
  function visibleEndpoint(id){
    const entry=index.get(id);if(!entry)throw Error(`Unknown graph endpoint: ${id}`);
    for(const parent of entry.parents)if(!opened.has(parent)&&!inlineFunction(index.get(parent).node))return parent;
    return id;
  }
  function segments(points){return points.slice(1).map((b,i)=>({a:points[i],b}));}
  function trafficCost(a,b,ignore=null,grid=false){
    const horizontal=Math.abs(a[1]-b[1])<.01;let cost=0;
    const between=(x,start,end)=>x>Math.min(start,end)+.1&&x<Math.max(start,end)-.1;
    for(const old of routedSegments){
      if(old.group===ignore)continue;
      const otherHorizontal=Math.abs(old.a[1]-old.b[1])<.01;
      if(horizontal!==otherHorizontal){
        const h=horizontal?{a,b}:old,v=horizontal?old:{a,b};
        const acrossNew=horizontal?(grid?v.a[0]>=Math.min(a[0],b[0])-.01&&v.a[0]<Math.max(a[0],b[0])-.01:between(v.a[0],a[0],b[0])):(grid?h.a[1]>=Math.min(a[1],b[1])-.01&&h.a[1]<Math.max(a[1],b[1])-.01:between(h.a[1],a[1],b[1]));
        const acrossOld=horizontal?between(h.a[1],v.a[1],v.b[1]):between(v.a[0],h.a[0],h.b[0]);
        if(acrossNew&&acrossOld)cost+=120;
      }else{
        const axis=horizontal?0:1,across=1-axis;
        if(Math.abs(a[across]-old.a[across])>5)continue;
        const overlap=Math.min(Math.max(a[axis],b[axis]),Math.max(old.a[axis],old.b[axis]))-Math.max(Math.min(a[axis],b[axis]),Math.min(old.a[axis],old.b[axis]));
        if(overlap>0)cost+=overlap*2;
      }
    }return cost;
  }
  function assignPorts(groups){
    const ports=new Map();
    groups.forEach(group=>['from','to'].forEach(end=>{
      const id=group[end],a=boxes.get(id),b=boxes.get(group[end==='from'?'to':'from']);
      const dx=b.x+b.w/2-a.x-a.w/2,dy=b.y+b.h/2-a.y-a.h/2;
      const side=Math.abs(dx)/(a.w+b.w)>=Math.abs(dy)/(a.h+b.h)?(dx<0?0:1):(dy<0?2:3);
      group[`${end}Port`]={side,slots:[]};
      for(let candidate=0;candidate<4;candidate++){
        const key=`${id}:${candidate}`,port={group,end,side:candidate,coordinate:candidate<2?b.y+b.h/2:b.x+b.w/2};
        if(!ports.has(key))ports.set(key,[]);ports.get(key).push(port);
      }
    }));
    ports.forEach(peers=>{
      peers.sort((a,b)=>a.coordinate-b.coordinate||a.group.key.localeCompare(b.group.key));
      peers.forEach((p,i)=>{p.group[`${p.end}Port`].slots[p.side]=(i+1)/(peers.length+1);});
    });
    ports.forEach(peers=>{
      const preferred=peers.filter(p=>p.group[`${p.end}Port`].side===p.side);
      preferred.forEach((p,i)=>{p.group[`${p.end}Port`].slots[p.side]=(i+1)/(preferred.length+1);});
    });
    groups.forEach(g=>{
      const a=boxes.get(g.from),b=boxes.get(g.to),f=g.fromPort,t=g.toPort;
      if((f.side^1)!==t.side)return;
      const horizontal=f.side<2,axis=horizontal?'y':'x',size=horizontal?'h':'w';
      const first=ports.get(`${g.from}:${f.side}`).filter(p=>p.group[`${p.end}Port`].side===p.side);
      const second=ports.get(`${g.to}:${t.side}`).filter(p=>p.group[`${p.end}Port`].side===p.side);
      if(first.length!==1||second.length!==1)return;
      const low=Math.max(a[axis]+20,b[axis]+20),high=Math.min(a[axis]+a[size]-20,b[axis]+b[size]-20);
      if(low<=high){const coordinate=(low+high)/2;f.slots[f.side]=(coordinate-a[axis])/a[size];t.slots[t.side]=(coordinate-b[axis])/b[size];}
    });
  }
  function route(from,to,serial,fromPort,toPort,region=null,forbidden=[]){
    const padding=16+(serial%3)*5;
    const blocks=[...obstacles,...forbidden].map(b=>({l:b.x-padding,r:b.x+b.w+padding,t:b.y-padding,b:b.y+b.h+padding}));
    const ports=(b,port)=>[
      {p:[b.x-padding-12,b.y+b.h*port.slots[0]],a:[b.x,b.y+b.h*port.slots[0]]},
      {p:[b.x+b.w+padding+12,b.y+b.h*port.slots[1]],a:[b.x+b.w,b.y+b.h*port.slots[1]]},
      {p:[b.x+b.w*port.slots[2],b.y-padding-12],a:[b.x+b.w*port.slots[2],b.y]},
      {p:[b.x+b.w*port.slots[3],b.y+b.h+padding+12],a:[b.x+b.w*port.slots[3],b.y+b.h]}
    ].map((p,i)=>{
      if(b.cylinder){
        if(i<2)p.p[1]=p.a[1]=Math.max(b.y+18,Math.min(b.y+b.h-18,p.a[1]));
        else{const offset=(p.a[0]-b.x-b.w/2)/(b.w/2),curve=18*Math.sqrt(Math.max(0,1-offset*offset));p.a[1]=i===2?b.y+18-curve:b.y+b.h-18+curve;}
      }
      return{...p,cost:i===port.side?0:45};
    });
    const starts=ports(from,fromPort),ends=ports(to,toPort);
    const xs=[...new Set([...blocks.flatMap(b=>[b.l,b.r]),...starts.map(p=>p.p[0]),...ends.map(p=>p.p[0]),0])].sort((a,b)=>a-b);
    const ys=[...new Set([...blocks.flatMap(b=>[b.t,b.b]),...starts.map(p=>p.p[1]),...ends.map(p=>p.p[1]),0])].sort((a,b)=>a-b);
    const nx=xs.length,count=nx*ys.length;
    const clear=(x,y)=>(!region||(x>=region.x+8&&x<=region.x+region.w-8&&y>=region.y+104&&y<=region.y+region.h-8))&&!blocks.some(b=>x>b.l+.01&&x<b.r-.01&&y>b.t+.01&&y<b.b-.01);
    const free=new Uint8Array(count);
    for(let y=0;y<ys.length;y++)for(let x=0;x<nx;x++)free[y*nx+x]=clear(xs[x],ys[y]);
    const position=p=>ys.indexOf(p[1])*nx+xs.indexOf(p[0]);
    const targetMap=new Map(ends.map(p=>[position(p.p),p])),startMap=new Map(starts.map(p=>[position(p.p),p.a]));
    const score=new Float64Array(count*3).fill(Infinity),parent=new Int32Array(count*3).fill(-1),heap=[],traffic=new Map();
    const heuristic=(x,y)=>Math.min(...ends.map(e=>Math.abs(x-e.p[0])+Math.abs(y-e.p[1])+e.cost));
    function push(item){let i=heap.length;heap.push(item);while(i){const p=(i-1)>>1;if(heap[p].f<=item.f)break;heap[i]=heap[p];i=p;}heap[i]=item;}
    function pop(){const first=heap[0],last=heap.pop();if(heap.length){let i=0;while(i*2+1<heap.length){let c=i*2+1;if(c+1<heap.length&&heap[c+1].f<heap[c].f)c++;if(heap[c].f>=last.f)break;heap[i]=heap[c];i=c;}heap[i]=last;}return first;}
    starts.forEach(port=>{const cell=position(port.p),state=cell*3+2;if(!free[cell])return;score[state]=port.cost;push({state,g:port.cost,f:port.cost+heuristic(...port.p)});});
    let terminal=-1,terminalScore=Infinity;
    while(heap.length){
      const current=pop(),state=current.state;if(current.g!==score[state])continue;
      if(current.f>=terminalScore)break;
      const cell=Math.floor(state/3),direction=state%3,x=cell%nx,y=Math.floor(cell/nx);
      if(targetMap.has(cell)&&free[cell]){const complete=current.g+targetMap.get(cell).cost;if(complete<terminalScore){terminal=state;terminalScore=complete;}}
      for(const[dx,dy,dir]of[[-1,0,0],[1,0,0],[0,-1,1],[0,1,1]]){
        const xx=x+dx,yy=y+dy;if(xx<0||xx>=nx||yy<0||yy>=ys.length)continue;
        const next=yy*nx+xx;if(!free[next]||!clear((xs[x]+xs[xx])/2,(ys[y]+ys[yy])/2))continue;
        const trafficKey=Math.min(cell,next)*2+dir;
        if(!traffic.has(trafficKey))traffic.set(trafficKey,trafficCost([xs[x],ys[y]],[xs[xx],ys[yy]],null,true));
        const nextState=next*3+dir,g=current.g+Math.abs(xs[xx]-xs[x])+Math.abs(ys[yy]-ys[y])+(direction!==2&&direction!==dir?40:0)+traffic.get(trafficKey);
        if(g>=score[nextState])continue;score[nextState]=g;parent[nextState]=state;push({state:nextState,g,f:g+heuristic(xs[xx],ys[yy])});
      }
    }
    if(terminal<0&&region)return route(from,to,serial,fromPort,toPort,null,forbidden);
    if(terminal<0)throw Error('No unobstructed connection route');
    const cells=[];for(let p=terminal;p>=0;p=parent[p])cells.push(Math.floor(p/3));cells.reverse();
    const points=[startMap.get(cells[0]),...cells.map(c=>[xs[c%nx],ys[Math.floor(c/nx)]]),targetMap.get(cells[cells.length-1]).a];
    return points.filter((p,i)=>i===0||i===points.length-1||!((p[0]===points[i-1][0]&&p[0]===points[i+1][0]&&(p[1]-points[i-1][1])*(points[i+1][1]-p[1])>=0)||(p[1]===points[i-1][1]&&p[1]===points[i+1][1]&&(p[0]-points[i-1][0])*(points[i+1][0]-p[0])>=0)));
  }
  function routeGroups(groups){
    const distance=g=>{const a=boxes.get(g.from),b=boxes.get(g.to);return Math.abs(a.x+a.w/2-b.x-b.w/2)+Math.abs(a.y+a.h/2-b.y-b.h/2);};
    const local=g=>index.get(g.from).thread&&index.get(g.from).thread===index.get(g.to).thread;
    groups.sort((a,b)=>Number(local(b))-Number(local(a))||distance(a)-distance(b)||a.key.localeCompare(b.key));
    assignPorts(groups);
    const routeGroup=g=>{
      const owners=[index.get(g.from).process,index.get(g.to).process];
      const forbidden=[...processBoxes].filter(([id])=>!owners.includes(id)).map(([,box])=>box);
      return route(boxes.get(g.from),boxes.get(g.to),g.serial,g.fromPort,g.toPort,local(g)?boxes.get(index.get(g.from).thread):null,forbidden);
    };
    groups.forEach((g,i)=>{g.serial=i;g.points=routeGroup(g);routedSegments.push(...segments(g.points).map(segment=>({...segment,group:g})));});
    const pathCost=points=>segments(points).reduce((sum,{a,b})=>sum+Math.abs(b[0]-a[0])+Math.abs(b[1]-a[1])+trafficCost(a,b),Math.max(0,points.length-2)*40);
    // Give congested routes another chance after every connection has a path.
    for(let pass=0;pass<2;pass++){
      const crowded=groups.map(g=>({g,cost:segments(g.points).reduce((sum,{a,b})=>sum+trafficCost(a,b,g),0)})).filter(item=>item.cost>0).sort((a,b)=>b.cost-a.cost).slice(0,10);
      for(const {g} of crowded){
        routedSegments=routedSegments.filter(s=>s.group!==g);
        const previous=pathCost(g.points),candidate=routeGroup(g);
        if(pathCost(candidate)<previous-1)g.points=candidate;
        routedSegments.push(...segments(g.points).map(segment=>({...segment,group:g})));
      }
    }
  }
  function labelPosition(points,width,height){
    const candidates=[];points.slice(1).forEach((p,i)=>{const a=points[i],length=Math.abs(p[0]-a[0])+Math.abs(p[1]-a[1]);if(length<30)return;for(const ratio of [.5,.3,.7])for(const shift of [0,24,-24,48,-48,80,-80,120,-120]){const horizontal=p[1]===a[1],anchor=[a[0]+(p[0]-a[0])*ratio,a[1]+(p[1]-a[1])*ratio],at=[anchor[0]+(horizontal?0:shift),anchor[1]+(horizontal?shift:0)];candidates.push({at,anchor,length,shift});}});
    const overlaps=(a,b)=>a.x<b.x+b.w&&a.x+a.w>b.x&&a.y<b.y+b.h&&a.y+a.h>b.y;
    candidates.forEach(c=>{c.box={x:c.at[0]-width/2-7,y:c.at[1]-height/2-5,w:width+14,h:height+10};c.cost=obstacles.filter(b=>overlaps(c.box,b)).length*100000+labels.filter(b=>overlaps(c.box,b)).length*10000+Math.abs(c.shift)*3-c.length/20;});
    candidates.sort((a,b)=>a.cost-b.cost);let chosen=candidates[0];
    const occupied=box=>obstacles.some(b=>overlaps(box,b))||labels.some(b=>overlaps(box,b));
    if(!chosen||occupied(chosen.box)){
      const anchor=chosen?.anchor||points[0];
      search:for(let radius=160;radius<=4000;radius+=60){
        for(const[dx,dy]of[[0,-1],[0,1],[-1,0],[1,0],[-1,-1],[1,-1],[-1,1],[1,1]]){
          const at=[anchor[0]+dx*radius,anchor[1]+dy*radius],box={x:at[0]-width/2-7,y:at[1]-height/2-5,w:width+14,h:height+10};
          if(!occupied(box)){chosen={at,anchor,box};break search;}
        }
      }
    }
    labels.push(chosen.box);return chosen;
  }
  function connection(layer,captionLayer,group){
    const {from,to,kind,edges}=group,color=edgeColors[kind]||edgeColors.call;
    const points=group.points;
    routePoints.push(...points);
    const label=edges.length===1?edgeLabel(edges[0],true):`${edges.length} ${kind} relationships`;
    const rows=lines(label,27),width=Math.max(...rows.map(t=>t.length))*7.2+20,height=rows.length*18+14;
    const place=labelPosition(points,width,height);
    const g=s('g',{class:`graph-edge ${kind}`,style:`--edge-color:${color}`,role:'button',tabindex:0,'aria-label':`${label}: ${index.get(from).node.name} to ${index.get(to).node.name}`,'data-from':from,'data-to':to,'data-edge-ids':edges.map(e=>e.id).join(' '),'data-kind':kind});
    const d=points.map((p,i)=>`${i?'L':'M'}${p[0]},${p[1]}`).join(' ');
    g.append(s('path',{d,class:'edge-hit'}),s('path',{d,class:'edge-line',stroke:color,'marker-end':`url(#arrow-${kind})`}));
    if(place.at[0]!==place.anchor[0]||place.at[1]!==place.anchor[1])g.append(s('path',{d:`M${place.anchor.join(',')} L${place.at.join(',')}`,class:'label-leader',stroke:color}));
    const caption=s('g',{class:'edge-caption',style:`--edge-color:${color}`,'data-edge-ids':edges.map(e=>e.id).join(' '),'aria-hidden':'true'});
    caption.append(s('rect',{x:place.at[0]-width/2,y:place.at[1]-height/2,width,height,rx:5,class:'edge-label-bg'}));
    const text=s('text',{x:place.at[0],y:place.at[1]-height/2+19,'text-anchor':'middle',class:'edge-label',fill:color});rows.forEach((row,i)=>text.append(s('tspan',{x:place.at[0],dy:i?18:0},row)));caption.append(text);
    caption.addEventListener('click',()=>edgeDetails(edges));captionLayer.append(caption);
    g.addEventListener('click',()=>edgeDetails(edges));g.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();edgeDetails(edges);}});layer.append(g);
  }
  function routedView(layouts){
    boxes=new Map();processBoxes=new Map();obstacles=[];routedSegments=[];
    const layers={background:s('g'),nodes:s('g')};
    layouts.forEach(l=>drawProcess(l,l.x,l.y,layers));
    let externalX=120;
    (phase.externals||[]).filter(n=>walkthroughVisible(n.id)).forEach(node=>{
      const w=node.allocations?350:300;
      card(layers.nodes,node,{x:externalX,y:20,w,h:cardHeight(node)},'#486173');externalX+=w+72;
    });
    drawStores(layers);
    const grouped=new Map();phase.connections.forEach(edge=>{if(!walkthroughVisible(edge.from)||!walkthroughVisible(edge.to))return;const from=visibleEndpoint(edge.from),to=visibleEndpoint(edge.to);if(from===to||!boxes.has(from)||!boxes.has(to))return;const step=edge.order&&from===edge.from?`:${edge.order.step}`:'';const key=`${from}>${to}:${edge.kind}${step}`;if(!grouped.has(key))grouped.set(key,{key,from,to,kind:edge.kind,edges:[]});grouped.get(key).edges.push(edge);});
    const groups=[...grouped.values()];routeGroups(groups);
    const score=groups.reduce((total,g)=>total+segments(g.points).reduce((sum,{a,b})=>sum+Math.abs(a[0]-b[0])+Math.abs(a[1]-b[1])+trafficCost(a,b,g)*2,0)+Math.max(0,g.points.length-2)*40,0);
    return{layers,groups,score,boxes,processBoxes,obstacles,routedSegments};
  }
  function chooseView(flow){
    const layouts=phase.processes.filter(p=>walkthroughVisible(p.id)).map(p=>processLayout(p,flow)),slots=phase.fixedIncident?{watchdog:[0,0],worker:[1,0],writer:[2,0]}:{api:[0,0],host:[1,0],watchdog:[2,0],manager:[3,0]};
    const columns=[],rows=[];let worker=0,writer=0;
    layouts.forEach(l=>{const[col,row]=slots[l.node.id]||(l.node.id.startsWith('writer')?[writer++,2]:[worker++,1]);l.col=col;l.row=row;columns[col]=Math.max(columns[col]||0,l.w);rows[row]=Math.max(rows[row]||0,l.h);});
    for(let i=0;i<columns.length;i++)columns[i]||=360;
    for(let i=0;i<rows.length;i++)rows[i]||=166;
    const xs=[],ys=[];columns.forEach((w,i)=>xs.push(i?xs[i-1]+columns[i-1]+220:120));rows.forEach((h,i)=>ys.push(i?ys[i-1]+rows[i-1]+240:processTop()));
    layouts.forEach(l=>{l.x=xs[l.col];l.y=ys[l.row];});let view=routedView(layouts);
    placeProcesses(layouts);const compact=routedView(layouts);if(compact.score<view.score)view=compact;
    return view;
  }
  function render(){
    boxes=new Map();processBoxes=new Map();obstacles=[];labels=[];routePoints=[];routedSegments=[];svg.replaceChildren();
    const defs=s('defs');Object.entries(edgeColors).forEach(([kind,color])=>{const marker=s('marker',{id:`arrow-${kind}`,viewBox:'0 0 10 10',refX:9,refY:5,markerWidth:7,markerHeight:7,orient:'auto-start-reverse'});marker.append(s('path',{d:'M 0 0 L 10 5 L 0 10 z',fill:kind==='inheritance'?'#fff':color,stroke:color}));defs.append(marker);});svg.append(defs);
    const viewKey=JSON.stringify([walkthrough.tour,phaseKey,scenario]);
    let view=walkthrough.active?walkthroughViews.get(viewKey):null;
    if(!view){
      const active=walkthrough.active;
      if(active){walkthrough.active=false;planningWalkthrough=true;}
      try{
        view=chooseView(true);
        if(!active&&[...opened].some(id=>index.get(id)?.node.kind==='thread'&&!inlineFunction(index.get(id).node))){const alternative=chooseView(false);if(alternative.score<view.score)view=alternative;}
        if(active)walkthroughViews.set(viewKey,view);
      }finally{walkthrough.active=active;planningWalkthrough=false;}
    }
    ({boxes,processBoxes,obstacles,routedSegments}=view);
    world=s('g');svg.append(world);const layers={background:view.layers.background,edges:s('g'),nodes:view.layers.nodes,captions:s('g')};Object.values(layers).forEach(l=>world.append(l));
    view.groups.forEach(g=>connection(layers.edges,layers.captions,g));
    if(walkthrough.active){
      world.querySelectorAll('[data-node], [data-boundary]').forEach(e=>{
        e.style.display=walkthroughVisible(e.dataset.node||e.dataset.boundary)?'':'none';
      });
      world.querySelectorAll('[data-edge-ids]').forEach(e=>{
        const visible=e.dataset.edgeIds.split(' ').some(id=>{
          const edge=phase.connections.find(edge=>edge.id===id);
          return edge&&walkthroughVisible(edge.from)&&walkthroughVisible(edge.to);
        });
        e.style.display=visible?'':'none';
      });
      const visibleBounds=new Map();
      for(const kind of ['thread','process'])index.forEach(({node},id)=>{
        if(node.kind!==kind||!walkthroughVisible(id)||!boxes.has(id))return;
        const b=boxes.get(id);
        if(inlineFunction(node)){visibleBounds.set(id,b);return;}
        const children=[...index].filter(([key,entry])=>entry.parents.at(-1)===id&&walkthroughVisible(key)&&boxes.has(key));
        const contents=children.map(([key])=>visibleBounds.get(key)||boxes.get(key));
        if(kind==='thread')index.forEach((entry,key)=>{if(entry.thread===id&&entry.node.kind!=='thread'&&walkthroughVisible(key)&&boxes.has(key))contents.push(boxes.get(key));});
        const size={...b,w:Math.min(b.w,Math.max(400,...contents.map(c=>c.x+c.w-b.x+20))),h:Math.min(b.h,Math.max(104,...contents.map(c=>c.y+c.h-b.y+20)))};
        visibleBounds.set(id,size);
        const boundary=world.querySelector(`[data-boundary="${id}"]`),header=world.querySelector(`[data-node="${id}"]`);
        if(boundary){boundary.setAttribute('width',size.w);boundary.setAttribute('height',size.h);}
        if(header){header.querySelector('rect')?.setAttribute('width',size.w);header.querySelector('.expand-icon')?.setAttribute('x',b.x+size.w-18);}
      });
    }
    bounds={x:0,y:0,w:Math.max(...[...boxes.values()].map(b=>b.x+b.w))+180,h:Math.max(...[...boxes.values()].map(b=>b.y+b.h))+180};
    labels.forEach(b=>{bounds.w=Math.max(bounds.w,b.x+b.w+50);bounds.h=Math.max(bounds.h,b.y+b.h+50);});
    routePoints.forEach(([x,y])=>{bounds.w=Math.max(bounds.w,x+50);bounds.h=Math.max(bounds.h,y+50);});
    bounds.x=Math.min(0,...labels.map(b=>b.x-30),...routePoints.map(p=>p[0]-30));bounds.y=Math.min(0,...labels.map(b=>b.y-30),...routePoints.map(p=>p[1]-30));bounds.w-=bounds.x;bounds.h-=bounds.y;
    document.getElementById('graph-status').textContent=walkthrough.active?`${phase.processes.filter(p=>walkthroughVisible(p.id)).length} processes represented · ${(phase.stores||[]).filter(n=>walkthroughVisible(n.id)).length} storage destinations revealed · ${view.groups.filter(g=>walkthroughVisible(g.from)&&walkthroughVisible(g.to)).length} visible relationships`:`${phase.processes.filter(p=>opened.has(p.id)).length} of ${phase.processes.length} processes open · ${(phase.stores||[]).length} storage destinations · ${phase.connections.length} relationships`;
    markSelected();applyWalkthroughHighlight();applyCamera();
  }
  function availableWidth(){return Math.max(280,viewport.clientWidth-(inspector.hidden?0:inspector.offsetWidth+24));}
  function applyCamera(){if(world)world.setAttribute('transform',`translate(${camera.x} ${camera.y}) scale(${camera.k})`);document.getElementById('zoom-value').textContent=`${Math.round(camera.k*100)}%`;document.getElementById('scale-hint').textContent=camera.k<.45?'Overview scale · choose a component or zoom in to read':'';}
  function fit(){const w=availableWidth(),h=viewport.clientHeight;camera.k=Math.min((w-50)/bounds.w,(h-50)/bounds.h,1.1);camera.x=(w-bounds.w*camera.k)/2-bounds.x*camera.k;camera.y=(h-bounds.h*camera.k)/2-bounds.y*camera.k;applyCamera();}
  function focusBox(b){if(!b)return;const w=availableWidth(),h=viewport.clientHeight;camera.k=Math.max(.55,Math.min((w-50)/(b.w+35),1));camera.x=(w-b.w*camera.k)/2-b.x*camera.k;camera.y=b.h*camera.k>h-120?60-b.y*camera.k:(h-b.h*camera.k)/2-b.y*camera.k;applyCamera();}
  function focusPair(a,b){if(!a||!b)return;const box={x:Math.min(a.x,b.x),y:Math.min(a.y,b.y),w:Math.max(a.x+a.w,b.x+b.w)-Math.min(a.x,b.x),h:Math.max(a.y+a.h,b.y+b.h)-Math.min(a.y,b.y)},w=availableWidth(),h=viewport.clientHeight;camera.k=Math.min((w-60)/box.w,(h-100)/box.h,1);camera.x=(w-box.w*camera.k)/2-box.x*camera.k;camera.y=(h-box.h*camera.k)/2-box.y*camera.k;applyCamera();}
  function focusNode(id){
    const node=index.get(id)?.node;
    if(!node?.sequence){focusBox(boxes.get(visibleEndpoint(id)));return;}
    const ids=[id,...node.sequence.edges.map(key=>phase.connections.find(e=>e.id===key).to)];
    phase.connections.filter(e=>ids.includes(e.from)&&index.get(e.to).node.dataRole&&e.kind==='data').forEach(e=>ids.push(e.to));
    const rects=ids.map(key=>boxes.get(visibleEndpoint(key))).filter(Boolean);
    const left=Math.min(...rects.map(b=>b.x)),top=Math.min(...rects.map(b=>b.y));
    const box={x:left-50,y:top-50,w:Math.max(...rects.map(b=>b.x+b.w))-left+100,h:Math.max(...rects.map(b=>b.y+b.h))-top+100};
    focusPair(box,box);
  }
  function zoom(factor,x=availableWidth()/2,y=viewport.clientHeight/2){const old=camera.k;camera.k=Math.min(2,Math.max(.05,camera.k*factor));camera.x=x-(x-camera.x)*camera.k/old;camera.y=y-(y-camera.y)*camera.k/old;applyCamera();}
  function focusStorage(){
    const storageBoxes=(phase.stores||[]).map(n=>boxes.get(n.id));if(!storageBoxes.length)return;
    storageFocused=true;inspector.hidden=true;document.getElementById('panel-toggle').textContent='Show details';document.getElementById('panel-toggle').setAttribute('aria-expanded','false');selected=null;selectedEdge=null;markSelected();
    const x=Math.min(...storageBoxes.map(b=>b.x)),y=Math.min(...storageBoxes.map(b=>b.y));
    const b={x,y:y-80,w:Math.max(...storageBoxes.map(b=>b.x+b.w))-x,h:Math.max(...storageBoxes.map(b=>b.y+b.h))-y+80};focusPair(b,b);
  }
  function setPhase(key,preserve=false,deferRender=false){
    if(walkthrough.active&&!walkthrough.transitioning)endWalkthrough(false);
    storageFocused=false;
    const priorOpened=preserve?[...opened]:[];
    phaseKey=window.lifecyclePhases[key]?key:'startup';phase=window.projectScenario(window.lifecyclePhases[phaseKey],walkthrough.active&&walkthrough.tour==='surge'?window.usbWalkthroughConfig:scenario);opened.clear();selected=null;selectedEdge=null;index=new Map();phase.processes.forEach(p=>register(p));(phase.externals||[]).forEach(n=>register(n));(phase.stores||[]).forEach(n=>register(n));
    priorOpened.filter(id=>index.has(id)).forEach(id=>opened.add(id));
    const edgeIds=new Set();phase.connections.forEach(e=>{if(!index.has(e.from)||!index.has(e.to)||!e.sources?.length||edgeIds.has(e.id))throw Error(`Invalid relationship ${e.id}`);edgeIds.add(e.id);});
    index.forEach(({node})=>node.sequence?.edges.forEach((id,i)=>{const e=phase.connections.find(edge=>edge.id===id);if(!e||e.from!==node.id||e.order?.step!==i+1||['ownership','inheritance'].includes(e.kind))throw Error(`Invalid sequence ${node.id}`);}));
    document.querySelectorAll('[data-phase]').forEach(b=>{if(b.dataset.phase===phaseKey)b.setAttribute('aria-current','page');else b.removeAttribute('aria-current');});
    document.getElementById('phase-title').textContent=phase.title;document.getElementById('phase-summary').textContent=phase.summary;
    document.getElementById('surge-evidence').hidden=!(phase.fixedIncident||(walkthrough.active&&walkthrough.tour==='surge'));
    configButton.disabled=Boolean(phase.fixedIncident);
    configButton.textContent=phase.fixedIncident?'Oct 21 · third VCP run':'Configure this run';
    if(phase.fixedIncident)closeConfiguration();
    inspector.replaceChildren(html('div','detail-type','EXPLORE THE GRAPH'),html('h2','','Choose a process'),html('p','','Open a process to reveal its threads. Open a thread for its classes and functions. Every arrow has exact endpoints and source evidence.'),html('h3','','Scope'),html('p','',phase.note));
    inspector.hidden=true;document.getElementById('panel-toggle').textContent='Show details';document.getElementById('panel-toggle').setAttribute('aria-expanded','false');
    if(!walkthrough.transitioning)updateWalkthroughCheckpoints();
    if(!deferRender){render();fit();}
  }
  function updateWalkthroughCheckpoints(){
    const select=document.getElementById('walkthrough-checkpoint');
    const tour=walkthrough.active?walkthrough.tour:phaseKey==='surge'?'surge':'lifecycle';
    const steps=walkthrough.active?walkthrough.steps:window.buildLifecycleWalkthrough(tour,scenario);
    const checkpoints=steps.map((step,i)=>({step,i})).filter(({step,i})=>!step.complete&&(i===0||step.stage!==steps[i-1].stage));
    const signature=JSON.stringify(checkpoints.map(({step,i})=>[step.stage,i]));
    if(select.dataset.checkpoints!==signature){
      select.replaceChildren(new Option('Jump to a checkpoint…',''));
      checkpoints.forEach(({step,i})=>select.append(new Option(`${step.stage} · step ${i+1}`,String(i))));
      select.dataset.checkpoints=signature;
    }
    select.value=walkthrough.active?String(checkpoints.filter(({i})=>i<=walkthrough.step).at(-1)?.i??''):'';
  }
  function applyWalkthroughHighlight(){
    const allocation=walkthrough.active?walkthrough.steps[walkthrough.step]?.allocationEvent:null;
    const visited=walkthrough.active?walkthrough.steps.slice(0,walkthrough.step+1):[];
    const introduced=new Set(visited.flatMap(step=>step.nodes));
    if(phase.fixedIncident){
      const lost=!walkthrough.active||visited.some(step=>step.stage==='Pipe delivery fails');
      const gap=!walkthrough.active||visited.some(step=>step.stage==='Writer fails');
      svg.querySelectorAll('[data-edge-ids]').forEach(e=>{
        const ids=e.dataset.edgeIds.split(' ');
        e.classList.toggle('delivery-broken',lost&&ids.includes('surge-pipe-write'));
        e.classList.toggle('delivery-stopped',gap&&ids.some(id=>['surge-write','surge-block-flush','surge-save-file'].includes(id)));
      });
      svg.querySelector('[data-node="sample-pipe"]')?.classList.toggle('delivery-broken',lost);
    }
    svg.querySelectorAll('[data-process-status]').forEach(element=>{
      const timeline=index.get(element.dataset.processStatus)?.node.statusTimeline||[];
      const current=walkthrough.active?timeline.filter(state=>!state.after||introduced.has(state.after)).at(-1):timeline.at(-1);
      if(current)element.replaceChildren(current.label);
    });
    const events=index.get('kernel-ftdi')?.node.allocations||[];
    const seen=new Set(visited.map(step=>step.allocationEvent).filter(Boolean));
    const latest=walkthrough.active?events.filter(event=>seen.has(event.id)).at(-1):events.at(-1);
    const unplugged=visited.some(step=>step.nodes.includes('usb-change'));
    svg.querySelector('[data-kernel-value]')?.replaceChildren(latest?latest.label:'Awaiting event');
    svg.querySelector('[data-kernel-status]')?.replaceChildren(latest?`Last allocation · ${latest.time}`:unplugged?'Unplug detected · no marked event yet':'Normal operation · no event shown');
    svg.querySelectorAll('[data-allocation-event]').forEach(e=>{
      e.style.display=!walkthrough.active||seen.has(e.dataset.allocationEvent)?'':'none';
      e.classList.toggle('allocation-current',e.dataset.allocationEvent===allocation);
      e.style.opacity=allocation&&e.dataset.allocationEvent!==allocation?'.4':'1';
    });
    svg.classList.toggle('walkthrough-running',walkthrough.active&&walkthrough.playing);
    const activeEdges=new Set(walkthrough.active?walkthrough.steps[walkthrough.step]?.edges||[]:[]);
    svg.querySelectorAll('[data-node]').forEach(e=>e.classList.toggle('walkthrough-active',walkthrough.active&&(walkthrough.current.has(e.dataset.node)||walkthrough.current.has(e.dataset.function))));
    svg.querySelectorAll('[data-edge-ids]').forEach(e=>e.classList.toggle('walkthrough-active',e.dataset.edgeIds.split(' ').some(id=>activeEdges.has(id))));
  }
  function updateWalkthroughControls(){
    updateWalkthroughCheckpoints();
    document.querySelector('.graph-shell').classList.toggle('walkthrough-mode',walkthrough.active);
    document.getElementById('walkthrough-controls').hidden=!walkthrough.active;
    document.getElementById('play-walkthrough').textContent=walkthrough.active?'Restart walkthrough':'Play walkthrough';
    configButton.disabled=walkthrough.active||Boolean(phase.fixedIncident);
    if(!walkthrough.active)return;
    const step=walkthrough.steps[walkthrough.step];
    document.getElementById('walkthrough-title').textContent=step.title;
    document.getElementById('walkthrough-description').textContent=step.description;
    document.getElementById('walkthrough-context').textContent=step.context||'';
    document.getElementById('walkthrough-connection').textContent=step.connection||'';
    document.getElementById('walkthrough-count').textContent=`${step.stage} · ${walkthrough.step+1} / ${walkthrough.steps.length}`;
    document.getElementById('walkthrough-previous').disabled=walkthrough.step===0;
    if(walkthrough.tour==='surge'){
      document.querySelectorAll('[data-phase]').forEach(b=>{if(b.dataset.phase==='surge')b.setAttribute('aria-current','page');else b.removeAttribute('aria-current');});
      document.getElementById('phase-title').textContent=`USB incident walkthrough · ${step.stage}`;
      document.getElementById('phase-summary').textContent='October 21, third VCP run. One representative stream: failed pipe delivery → writer reports failure → acquisition worker fails → watchdog observes and attempts recovery. Kernel causality remains unresolved.';
      configButton.textContent='USB incident · representative stream';
    }
    const playbackButton=document.getElementById('walkthrough-pause'),playbackLabel=walkthrough.playing?'Pause':'Resume';
    playbackButton.setAttribute('aria-label',playbackLabel);playbackButton.title=playbackLabel;
    playbackButton.dataset.playing=String(walkthrough.playing);
    document.getElementById('walkthrough-pause').disabled=walkthrough.complete;
    document.getElementById('walkthrough-next').disabled=walkthrough.complete;
  }
  function scheduleWalkthrough(){
    clearTimeout(walkthrough.timer);
    if(walkthrough.active&&walkthrough.playing&&!walkthrough.complete){
      const step=walkthrough.steps[walkthrough.step],words=`${step.title} ${step.description} ${step.connection||''}`.split(/\s+/).length;
      const pace=Number(document.getElementById('walkthrough-speed').value);
      walkthrough.timer=setTimeout(()=>showWalkthroughStep(walkthrough.step+1),Math.max(pace,words*300*pace/8000));
    }
  }
  function focusWalkthrough(){
    const rects=[...walkthrough.current].map(id=>boxes.get(visibleEndpoint(id))).filter(Boolean);
    if(walkthrough.complete||!rects.length)return;
    let b=rects[0];const w=availableWidth(),h=viewport.clientHeight;
    const entering=walkthrough.cameraPhase!==phaseKey;
    if(entering){walkthrough.cameraPhase=phaseKey;camera.k=.85;}
    const edge=phase.connections.find(e=>walkthrough.steps[walkthrough.step]?.edges.includes(e.id));
    if(edge){
      const peer=boxes.get(edge.from===walkthrough.steps[walkthrough.step].nodes[0]?edge.to:edge.from);
      if(peer){
        const x=Math.min(b.x,peer.x),y=Math.min(b.y,peer.y);
        const pair={x,y,w:Math.max(b.x+b.w,peer.x+peer.w)-x,h:Math.max(b.y+b.h,peer.y+peer.h)-y};
        if(pair.w*camera.k<w-60&&pair.h*camera.k<h-120)b=pair;
      }
    }
    const left=b.x*camera.k+camera.x,top=b.y*camera.k+camera.y;
    if(entering||left<30||top<30||left+b.w*camera.k>w-30||top+b.h*camera.k>h-30){
      camera.x=(w-b.w*camera.k)/2-b.x*camera.k;
      camera.y=90-b.y*camera.k;
    }
    applyCamera();
  }
  function pauseWalkthrough(){
    if(!walkthrough.active||!walkthrough.playing)return;
    walkthrough.playing=false;clearTimeout(walkthrough.timer);updateWalkthroughControls();applyWalkthroughHighlight();
  }
  function showWalkthroughStep(position){
    clearTimeout(walkthrough.timer);
    const step=walkthrough.steps[position];if(!step)return;
    walkthrough.step=position;
    if(walkthrough.phase!==step.phase){
      walkthrough.phase=step.phase;walkthrough.revealed.clear();walkthrough.complete=false;walkthrough.transitioning=true;
      setPhase(step.phase,false,true);walkthrough.transitioning=false;
      history.replaceState(null,'',`#${walkthrough.tour==='surge'?'surge':step.phase}`);
    }
    selected=null;selectedEdge=null;inspector.hidden=true;
    document.getElementById('panel-toggle').textContent='Show details';document.getElementById('panel-toggle').setAttribute('aria-expanded','false');
    walkthrough.current.clear();
    walkthrough.revealed.clear();opened.clear();
    let start=position;while(start>0&&walkthrough.steps[start-1].phase===step.phase)start--;
    const revealedIds=new Set(walkthrough.steps.slice(start,position+1).flatMap(s=>s.nodes));
    index.forEach((entry,id)=>{
      if(!revealedIds.has(id))return;
      if(step.nodes.includes(id))walkthrough.current.add(id);walkthrough.revealed.add(id);
      entry.parents.forEach(parent=>{walkthrough.revealed.add(parent);opened.add(parent);});
    });
    walkthrough.complete=step.complete;
    index.forEach(({node},id)=>{if(expandable(node))opened.add(id);});
    if(step.complete)walkthrough.playing=false;
    updateWalkthroughControls();render();focusWalkthrough();scheduleWalkthrough();
  }
  function startWalkthrough(){beginWalkthrough(0,true);}
  function beginWalkthrough(position,playing){
    clearTimeout(walkthrough.timer);closeConfiguration();storageFocused=false;
    walkthrough.tour=walkthrough.active?walkthrough.tour:phaseKey==='surge'?'surge':'lifecycle';
    walkthrough.steps=window.buildLifecycleWalkthrough(walkthrough.tour,scenario);
    walkthrough.active=true;walkthrough.playing=playing;walkthrough.phase=null;walkthrough.cameraPhase=null;walkthrough.complete=false;
    showWalkthroughStep(position);
    window.scrollTo({top:0,behavior:'instant'});
  }
  function endWalkthrough(refresh=true){
    const restoreIncident=walkthrough.active&&walkthrough.tour==='surge';
    clearTimeout(walkthrough.timer);walkthrough.active=false;walkthrough.playing=false;walkthrough.current.clear();walkthrough.complete=false;
    if(restoreIncident)setPhase('surge',false,true);
    updateWalkthroughControls();applyWalkthroughHighlight();
    if(refresh){render();fit();}
  }
  function configurationMenu(){
    const root=document.getElementById('stream-controls');root.replaceChildren();
    const update=()=>{configurationMenu();setPhase(phaseKey||'startup',true);};
    scenario.streams.forEach((stream,i)=>{
      const row=html('div','stream-config'),name=html('strong','',`Stream ${i+1}`),device=html('select');device.setAttribute('aria-label',`Device for stream ${i+1}`);
      for(const value of ['Pod8206HR','Pod8401HR']){const option=html('option','',value);option.value=value;option.selected=value===stream.device;device.append(option);}
      device.addEventListener('change',()=>{stream.device=device.value;update();});
      const outputs=html('details','output-menu');outputs.append(html('summary','',`Outputs: ${stream.sinks.map(s=>s.toUpperCase()).join(' + ')}`));
      const choices=html('fieldset');choices.append(html('legend','',`Outputs for stream ${i+1}`));
      for(const [value,label] of [['csv','CSV file'],['edf','EDF+ file'],['pvfs','PVFS file'],['influx','InfluxDB'],['quest','QuestDB']]){
        const item=html('label'),input=html('input');input.type='checkbox';input.checked=stream.sinks.includes(value);input.disabled=input.checked&&stream.sinks.length===1;input.setAttribute('aria-label',`${label} for stream ${i+1}`);
        input.addEventListener('change',()=>{if(input.checked)stream.sinks.push(value);else if(stream.sinks.length>1)stream.sinks=stream.sinks.filter(s=>s!==value);else{input.checked=true;return;}const wasOpen=outputs.open;update();document.querySelectorAll('.output-menu')[i].open=wasOpen;});item.append(input,document.createTextNode(label));choices.append(item);
      }
      choices.append(html('p','','Select at least one output.'));outputs.append(choices);
      const remove=html('button','','Remove');remove.setAttribute('aria-label',`Remove stream ${i+1}`);remove.disabled=scenario.streams.length===1;remove.addEventListener('click',()=>{scenario.streams.splice(i,1);update();});
      row.append(name,device,outputs,remove);root.append(row);
    });
    const writers=scenario.streams.filter(s=>s.sinks.includes('pvfs')).length;
    document.getElementById('scenario-summary').textContent=`${scenario.streams.length} acquisition worker${scenario.streams.length===1?'':'s'}${writers?` + ${writers} PVFS writer${writers===1?'':'s'}`:''}`;
    document.getElementById('add-stream').disabled=scenario.streams.length>=4;
    document.getElementById('show-persistence').checked=scenario.persistence;
  }
  const configPanel=document.getElementById('run-config'),configButton=document.getElementById('configure-run');
  document.getElementById('play-walkthrough').addEventListener('click',startWalkthrough);
  document.getElementById('walkthrough-restart').addEventListener('click',startWalkthrough);
  document.getElementById('walkthrough-pause').addEventListener('click',()=>{if(walkthrough.playing)pauseWalkthrough();else{walkthrough.playing=true;updateWalkthroughControls();applyWalkthroughHighlight();scheduleWalkthrough();}});
  document.getElementById('walkthrough-checkpoint').addEventListener('change',e=>{
    if(e.target.value==='')return;
    const position=Number(e.target.value);
    if(walkthrough.active){pauseWalkthrough();showWalkthroughStep(position);}
    else beginWalkthrough(position,false);
  });
  document.getElementById('walkthrough-next').addEventListener('click',()=>{pauseWalkthrough();showWalkthroughStep(walkthrough.step+1);});
  document.getElementById('walkthrough-previous').addEventListener('click',()=>{pauseWalkthrough();showWalkthroughStep(walkthrough.step-1);});
  document.getElementById('walkthrough-speed').addEventListener('change',scheduleWalkthrough);
  document.getElementById('walkthrough-exit').addEventListener('click',()=>endWalkthrough());
  function positionConfiguration(){
    if(configPanel.hidden)return;
    const anchor=configButton.getBoundingClientRect(),width=Math.min(440,window.innerWidth-24);
    configPanel.style.width=`${width}px`;
    configPanel.style.left=`${Math.max(12,Math.min(anchor.right-width,window.innerWidth-width-12))}px`;
    const top=Math.min(anchor.bottom+8,Math.max(12,window.innerHeight-240));
    configPanel.style.top=`${top}px`;configPanel.style.maxHeight=`${Math.max(200,window.innerHeight-top-16)}px`;
  }
  function closeConfiguration(restoreFocus=false){configPanel.hidden=true;configButton.setAttribute('aria-expanded','false');if(restoreFocus)configButton.focus();}
  configButton.addEventListener('click',()=>{if(!configPanel.hidden){closeConfiguration();return;}configPanel.hidden=false;configButton.setAttribute('aria-expanded','true');positionConfiguration();document.getElementById('close-config').focus();});
  document.getElementById('close-config').addEventListener('click',()=>closeConfiguration(true));
  document.addEventListener('keydown',e=>{if(e.key==='Escape'&&!configPanel.hidden){e.preventDefault();closeConfiguration(true);}});
  document.addEventListener('click',e=>{if(!configPanel.hidden&&!configPanel.contains(e.target)&&!configButton.contains(e.target))closeConfiguration();});
  window.addEventListener('resize',positionConfiguration);
  window.addEventListener('scroll',positionConfiguration,{passive:true});
  document.getElementById('add-stream').addEventListener('click',()=>{if(scenario.streams.length>=4)return;scenario.streams.push({device:'Pod8401HR',sinks:['csv']});configurationMenu();setPhase(phaseKey,true);});
  document.getElementById('reset-scenario').addEventListener('click',()=>{scenario.streams=[{device:'Pod8206HR',sinks:['csv']}];scenario.persistence=false;configurationMenu();setPhase(phaseKey);});
  document.getElementById('show-persistence').addEventListener('change',e=>{scenario.persistence=e.target.checked;setPhase(phaseKey,true);});
  document.querySelectorAll('[data-phase]').forEach(b=>b.addEventListener('click',()=>{if(location.hash!==`#${b.dataset.phase}`)history.pushState(null,'',`#${b.dataset.phase}`);setPhase(b.dataset.phase);}));
  window.addEventListener('hashchange',()=>setPhase(location.hash.slice(1)));
  window.addEventListener('popstate',()=>setPhase(location.hash.slice(1)));
  document.getElementById('collapse').addEventListener('click',()=>{endWalkthrough(false);storageFocused=false;opened.clear();selected=null;selectedEdge=null;render();fit();});
  document.getElementById('expand-all').addEventListener('click',()=>{endWalkthrough(false);phase.processes.forEach(p=>opened.add(p.id));render();focusBox(processBoxes.get(index.get(selected)?.process||phase.processes[0].id));});
  document.getElementById('fit').addEventListener('click',()=>{storageFocused=false;fit();});document.getElementById('zoom-in').addEventListener('click',()=>zoom(1.3));document.getElementById('zoom-out').addEventListener('click',()=>zoom(1/1.3));
  document.getElementById('show-storage').addEventListener('click',()=>{closeConfiguration();focusStorage();});
  document.getElementById('panel-toggle').addEventListener('click',e=>{inspector.hidden=!inspector.hidden;e.currentTarget.textContent=inspector.hidden?'Show details':'Hide details';e.currentTarget.setAttribute('aria-expanded',String(!inspector.hidden));if(selected)focusNode(selected);else fit();});
  svg.addEventListener('wheel',e=>{e.preventDefault();const b=svg.getBoundingClientRect();zoom(Math.exp(-e.deltaY*.0015),e.clientX-b.left,e.clientY-b.top);},{passive:false});
    svg.addEventListener('pointerdown',e=>{if(e.target.closest('[role="button"],.edge-caption'))return;drag={x:e.clientX,y:e.clientY,cx:camera.x,cy:camera.y};svg.setPointerCapture(e.pointerId);});
  svg.addEventListener('pointermove',e=>{if(drag){camera.x=drag.cx+e.clientX-drag.x;camera.y=drag.cy+e.clientY-drag.y;applyCamera();}});svg.addEventListener('pointerup',()=>{drag=null;});svg.addEventListener('pointercancel',()=>{drag=null;});
  document.getElementById('fullscreen').addEventListener('click',async()=>{pauseWalkthrough();if(document.fullscreenElement)await document.exitFullscreen();else await viewport.requestFullscreen();if(selected)focusNode(selected);else if(storageFocused)focusStorage();else if(walkthrough.active)focusWalkthrough();else fit();});
  new ResizeObserver(()=>{if(bounds){if(selected)focusNode(selected);else if(storageFocused)focusStorage();else if(walkthrough.active)focusWalkthrough();else fit();}}).observe(viewport);
  configurationMenu();setPhase(location.hash.slice(1));
})();
