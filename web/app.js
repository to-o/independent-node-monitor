(function () {
  'use strict';
  const $ = id => document.getElementById(id);
  const MIB = 1048576;
  const state = { status: null, job: null, rows: [], selected: null, pinned: false, mode: 'overall', expanded: false, page: 'overview', busy: false, selection: new Set(), detailSeq: 0, pendingRefresh: false };
  const SITES = {google:'Google',openai:'OpenAI API'};
  const labels = {
    queued:['等待中','neutral'], running:['采样中','live'], stopping:['正在停止','warning'], starting:['准备中','live'],
    stopped:['已停止','neutral'], completed:['已完成','good'], failed:['任务失败','bad'], complete:['已完成','good']
  };
  const esc = v => String(v ?? '').replace(/[&<>"']/g, c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const num = v => (typeof v === 'number' && Number.isFinite(v)) ? v : (typeof v === 'string' && v.trim() && Number.isFinite(Number(v))) ? Number(v) : null;
  const present = v => num(v) !== null;
  const nfmt = (v,d=1) => present(v) ? Number(v).toLocaleString('zh-CN',{maximumFractionDigits:d,minimumFractionDigits:0}) : '—';
  const whole = v => nfmt(v,0);
  const percent = v => present(v) ? nfmt(v,1)+'%' : '—';
  const millis = v => present(v) ? nfmt(v,0)+' ms' : '—';
  const speed = v => present(v) ? nfmt(v,2)+' Mbps' : '—';
  const fmtDate = (v,short=false) => {
    if(v===null || v===undefined || v==='') return '—';
    let d=new Date(typeof v==='number' && v<1e12 ? v*1000 : v);
    if(!Number.isFinite(d.getTime())) return '—';
    return new Intl.DateTimeFormat('zh-CN',{timeZone:'Asia/Shanghai',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',...(short?{}:{second:'2-digit'}),hourCycle:'h23'}).format(d);
  };
  const dt = v => { if(v===null || v===undefined || v==='')return null;const x=new Date(typeof v==='number'&&v<1e12?v*1000:v).getTime();return Number.isFinite(x)?x:null; };
  const first = (...vs) => vs.find(x=>x!==null && x!==undefined && x!=='');
  const idOf = o => String(first(o?.id,o?.node_id,o?.node) ?? '');
  const nameOf = o => String(first(o?.name,o?.node_name,o?.node,o?.id) ?? '未命名节点');
  const jobName=j=>String(first(j?.name,j?.config?.name) ?? '节点稳定性测试');
  const activeJob=j=>['queued','running','starting','stopping'].includes(j?.status);
  const badge = status => {const p=labels[status]||['状态未知','neutral'];return '<span class="badge '+p[1]+'">'+p[0]+'</span>';};
  function setNotice(s){$('notice').hidden=!s;$('notice').textContent=s||'';}
  async function api(path,opts={}){
    const headers = {'Accept':'application/json',...opts.headers};
    const req={...opts,headers,cache:'no-store',credentials:'same-origin'};
    const response=await fetch(path,req);
    let data;
    try{data=await response.json();}catch{throw new Error('服务返回无法识别的数据');}
    if(!response.ok)throw new Error(typeof data?.error==='string'?data.error:'请求失败（'+response.status+'）');
    return data;
  }
  function siteMetric(n,s,k){
    const map={success_pct:'pct',p50:'p50_ms',p95:'p95_ms',p99:'p99_ms',jitter:'jitter_ms',connect:'connect_p50_ms',ttfb:'ttfb_p50_ms'};
    return first(n?.[s+'_'+map[k]],k==='success_pct'?n?.metrics?.[s]?.success_pct:k==='connect'?n?.metrics?.[s]?.connect?.p50:k==='ttfb'?n?.metrics?.[s]?.ttfb?.p50:n?.metrics?.[s]?.total?.[k]);
  }
  const downMetric=n=>first(n?.download_mbps_median,n?.metrics?.download?.mbps?.p50,n?.download_median_mbps);
  const scored=n=>n?.status==='ranked' && !n?.provisional && present(n?.score);
  const eligible=n=>n?.status!=='no_data'&&present(n?.score);
  function pctClass(v){if(!present(v))return 'na';if(v>=98)return 'good';if(v>=90)return 'warning';return 'bad';}
  function showPage(p){
    state.page=p;
    $('overview-page').hidden=p!=='overview';$('history-page').hidden=p!=='history';
    $('current-nav').classList.toggle('active',p==='overview');$('history-nav').classList.toggle('active',p==='history');
    if(p==='history')renderHistory();
  }
  function plannedFor(j){let p=num(j?.planned_slots);if(p!==null)return p;const i=num(j?.config?.interval_minutes),h=num(j?.config?.duration_hours);return i>0&&h>0?Math.ceil(h*60/i):null;}
  function totalNodes(j){return Array.isArray(j?.config?.node_ids)?j.config.node_ids.length:state.rows.length||null;}
  function renderCampaign(){
    const j=state.job;
    if(!j){
      $('task-title').textContent='暂无测试任务';$('task-subtitle').textContent='新建一个持续采样任务，评估节点稳定性。';$('task-status').className='badge neutral';$('task-status').textContent='尚未开始';$('progress-section').hidden=true;$('campaign-meta').innerHTML='';$('stop-task').hidden=true;return;
    }
    const c=j.config||{},slots=j.slots||{}, planned=plannedFor(j);
    const completed=num(slots.complete)??num(slots.completed)??0;
    const observed=Object.entries(slots).reduce((a,[k,v])=>a+((['running','queued','pending'].includes(k))?0:(num(v)??0)),0);
    const errors=Math.max(0,observed-completed);
    const p=planned>0?Math.min(100,Math.max(0,observed/planned*100)):0;
    const isCurrent=j.id===state.status?.active_id;
    $('task-title').textContent=jobName(j);
    $('task-subtitle').textContent=(j.is_baseline?'初始测试 · 现有采集记录':isCurrent?'当前测试':'历史记录')+' · '+(totalNodes(j)===null?'节点数量待加载':whole(totalNodes(j))+' 个节点')+' · 独立测试环境';
    let status=labels[j.status]||['状态未知','neutral'];
    $('task-status').className='badge '+status[1];$('task-status').textContent=status[0];
    $('stop-task').hidden=!state.status?.write_enabled||!activeJob(j)||j.is_baseline||j.status==='stopping';
    $('progress-section').hidden=planned===null||planned===0;
    $('progress-caption').textContent='已处理轮次';
    $('progress-amount').textContent=whole(observed)+' / '+whole(planned)+' 轮';
    $('progress-bar').style.width=p+'%';
    $('progress-notes').innerHTML='<span>有效完成 '+whole(completed)+' 轮'+(errors?' · 未完整 '+whole(errors)+' 轮':'')+'</span><span>'+ (j.status==='completed'?'采样计划已结束':nfmt(p,1)+'% 已处理')+'</span>';
    const entries=[
      ['站点采样',present(c.interval_minutes)?nfmt(c.interval_minutes,1)+' 分钟/轮':'—'],
      ['下载测速',Number(c.download_interval_minutes)===0?'已关闭':present(c.download_interval_minutes)?nfmt(c.download_interval_minutes,1)+(c.legacy_download_rotation?' 分钟/轮换批':' 分钟/轮'):'—'],
      ['测试时长',present(c.duration_hours)?whole(c.duration_hours)+' 小时':'—'],
      ['开始时间',fmtDate(first(j.start,j.started_utc),true)],
      ['预计结束',fmtDate(j.end,true)]
    ];
    if(activeJob(j)&&j.status==='running'){
      const start=dt(j.start),i=num(c.interval_minutes),end=dt(j.end);
      if(start!==null&&i>0&&end!==null){
        const next=start+Math.max(0,Math.ceil(((dt(state.status?.server_now)??Date.now())-start)/(i*60000)))*i*60000;
        if(next<end)entries.push(['下一计划采样',fmtDate(next,true)]);
      }
    }
    $('campaign-meta').innerHTML=entries.map(([k,v])=>'<div><small>'+esc(k)+'</small><strong>'+esc(v)+'</strong></div>').join('');
  }
  function compare(mode,a,b){
    // Never outrank sufficiently sampled nodes with provisional estimates.
    const grp=n=>mode==='download'?(present(downMetric(n))?scored(n)?2:1:0):mode==='openai'?(present(siteMetric(n,'openai','success_pct'))?scored(n)?2:1:0):scored(n)?2:eligible(n)?1:0;
    if(grp(b)!==grp(a))return grp(b)-grp(a);
    const val=(n,k)=>num(k(n))??-Infinity;
    const descending=k=>val(b,k)-val(a,k);
    const ascending=k=>(num(k(a))??Infinity)-(num(k(b))??Infinity);
    let res=mode==='openai'?(descending(n=>siteMetric(n,'openai','success_pct'))||ascending(n=>siteMetric(n,'openai','p95'))||descending(n=>n.coverage_pct)):
      mode==='download'?(descending(downMetric)||descending(n=>n.download_samples)||descending(n=>n.coverage_pct)):
      (descending(n=>n.score)||descending(n=>n.confidence_pct)||descending(n=>n.selected_success_pct));
    return res||nameOf(a).localeCompare(nameOf(b),'zh-CN');
  }
  function renderRecommend(){
    const list=state.rows.filter(scored).sort((a,b)=>compare('overall',a,b));
    const rec=list[0];
    if(!rec){
      $('recommend-title').textContent=state.job?'样本不足，暂不确定最高分':'等待开始第一轮测试';
      $('recommend-text').textContent=state.job?'初期数据可能受短时波动影响。待有效采样达到评分条件后再确定综合排名。':'持续采样才能发现下载快但偶发断流的节点。';
      $('recommend-detail').hidden=true;return;
    }
    $('recommend-title').textContent='当前综合最高分 · '+nameOf(rec);
    const hints=[];
    if(present(rec.both_pct))hints.push('双站同时可达 '+percent(rec.both_pct));
    if(present(rec.coverage_pct))hints.push('采样覆盖 '+percent(rec.coverage_pct));
    if(present(rec.max_failure_streak))hints.push('最长连续失败 '+whole(rec.max_failure_streak)+' 轮');
    if(present(rec.score))hints.push('综合 '+nfmt(rec.score,1)+' 分');
    $('recommend-text').textContent=hints.join(' · ')||'当前满足评分条件的样本中综合得分最高';
    $('recommend-detail').hidden=false;$('recommend-detail').dataset.nodeId=idOf(rec);
  }
  function siteCell(n,s){
    const pct=siteMetric(n,s,'success_pct'),p95=siteMetric(n,s,'p95'),m=n.metrics?.[s],attempts=m?.attempts;
    return '<span class="metric-main '+pctClass(pct)+'">'+percent(pct)+'</span><span class="cell-sub">'+(present(p95)?'P95 '+millis(p95):'P95 —')+(present(attempts)?' · '+whole(attempts)+' 次':'')+'</span>';
  }
  function renderRank(){
    const query=$('search').value.trim().toLowerCase();
    const sorted=state.rows.slice().sort((a,b)=>compare(state.mode,a,b));
    const matches=sorted.map((n,i)=>({n,i})).filter(({n})=>nameOf(n).toLowerCase().includes(query));
    const shown=state.expanded||query?matches:matches.slice(0,10);
    $('node-count').textContent=sorted.length?whole(sorted.length):'';
    if(!shown.length){
      $('rank-body').innerHTML='<tr><td colspan="8" class="empty-cell">'+(query?'未找到匹配节点':state.job?'还没有可展示的采样记录':'暂无测试数据')+'</td></tr>';
    }else{
      $('rank-body').innerHTML=shown.map(({n,i})=>{
        const nid=esc(idOf(n)),score=num(n.score), valid=scored(n),obs=first(n.rounds,n.download_attempts),expected=n.expected_rounds;
        const rank=valid&&((state.mode!=='download'||present(downMetric(n)))&&(state.mode!=='openai'||present(siteMetric(n,'openai','success_pct'))))?'<span class="'+(i<3?'rank-top':'rank-number')+'">'+(i+1)+'</span>':'<span class="rank-number">—</span>';
        const d=downMetric(n);
        return '<tr class="rank-row" data-node-id="'+nid+'"><td>'+rank+'</td><td><button type="button" data-detail="'+nid+'" class="node-button node-label">'+esc(nameOf(n))+'</button><span class="cell-sub">'+(valid?'已评分':eligible(n)?'暂定 · 样本不足':'等待采样')+(present(n.factor)&&Number(n.factor)!==1?' · '+nfmt(n.factor,2)+'×':'')+'</span></td><td><span class="score '+(score===null?'na':'')+'">'+nfmt(score,1)+'</span><span class="score-sub">'+(present(n.score)&&present(n.confidence_pct)?'置信 '+percent(n.confidence_pct):'')+'</span></td><td data-label="Google">'+siteCell(n,'google')+'</td><td data-label="OpenAI API">'+siteCell(n,'openai')+'</td><td data-label="下载"><span class="metric-main '+(!present(d)?'na':'')+'">'+speed(d)+'</span><span class="cell-sub">'+(present(n.download_samples)&&n.download_samples>0?whole(n.download_samples)+' 次有效测速':'未测速')+'</span></td><td data-label="样本覆盖"><span class="metric-main '+(!present(n.coverage_pct)?'na':'')+'">'+percent(n.coverage_pct)+'</span><span class="cell-sub">'+whole(obs)+' / '+whole(expected)+' 轮</span></td><td><button type="button" class="arrow" aria-label="查看 '+esc(nameOf(n))+' 详情" data-detail="'+nid+'">›</button></td></tr>';
      }).join('');
    }
    $('ranking-summary').textContent=matches.length?'显示 '+shown.length+' / '+matches.length+' 个节点 · 已评分 '+sorted.filter(scored).length+' 个':'暂无可展示节点';
    $('show-all').hidden=matches.length<=10||!!query;$('show-all').textContent=state.expanded?'收起列表':'展开全部 '+matches.length+' 个节点';
  }
  function renderHistory(){
    const rows=(state.status?.jobs||[]).slice().sort((a,b)=>(dt(first(b.start,b.created_utc))??0)-(dt(first(a.start,a.created_utc))??0));
    $('history-list').innerHTML=rows.length?rows.map(j=>'<button class="history-row" data-job="'+esc(j.id)+'" type="button"><span class="history-info"><b>'+esc(jobName(j))+'</b><small>'+esc(fmtDate(first(j.start,j.created_utc),true))+' · '+esc(nfmt(j.config?.duration_hours,1))+' 小时 · '+esc(nfmt(j.config?.interval_minutes,1))+' 分钟/轮 · '+esc(whole(j.config?.node_ids?.length))+' 节点</small></span>'+badge(j.status)+'<span aria-hidden="true" class="arrow">›</span></button>').join(''):'<div class="history-empty">暂无历史任务</div>';
  }
  async function refresh(){
    if(state.busy){state.pendingRefresh=true;return;}
    state.busy=true;$('refresh').disabled=true;
    try{
      const status=await api('/api/status');
      state.status=status;
      if(!state.pinned || !(status.jobs||[]).some(j=>j.id===state.selected))state.selected=status.active_id||(status.jobs||[]).at(-1)?.id||null;
      const match=(status.jobs||[]).find(j=>j.id===state.selected);
      state.job=match||null;
      if(match){
        const id=match.id;
        const rank=await api('/api/jobs/'+encodeURIComponent(id)+'/rank');
        if(state.selected===id){state.job=rank.job||match;state.rows=Array.isArray(rank.nodes)?rank.nodes:[];}
      }else state.rows=[];
      $('create-task').disabled=!status.write_enabled;$('create-task').title=status.write_enabled?'新建独立测试任务':'当前服务为只读模式';
      $('export-control').hidden=!state.job;$('export-button').hidden=!state.job;renderCampaign();renderRecommend();renderRank();renderHistory();setNotice('');
      $('last-sync').textContent='北京时间 '+fmtDate(Date.now(),true)+' 已同步';
    }catch(e){
      setNotice('同步失败：'+e.message+'。如有旧结果，暂保留上次数据。');$('last-sync').textContent='数据未同步';
    }finally{state.busy=false;$('refresh').disabled=false;if(state.pendingRefresh){state.pendingRefresh=false;refresh();}}
  }
  function sampleState(sample){
    if(!sample||sample.valid_round===false||sample.included_in_score===false)return 'missing';
    const s=String(sample.status||'').toLowerCase();
    if(['ok','success','reachable','pass'].includes(s))return 'ok';
    if(['reserved','skipped','missing','not_run','not_tested','not_attempted','budget','budget_exhausted','not_scheduled','disabled','pending','wifi_unavailable','missed','interrupted','invalid','running','cancelled'].includes(s))return 'missing';
    const h=num(sample.http),err=String(sample.error_kind||'').toLowerCase();
    if((h!==null&&[403,429].includes(h))||/reject|rate.limit|blocked|challenge|http.status/.test(err))return 'reject';
    return 'fail';
  }
  function reason(sample){
    const ok=sampleState(sample)==='ok';
    if(ok)return sample.site==='openai'?'网关可达':'访问成功';
    if(sampleState(sample)==='missing')return '未测量';
    const r=String(sample.status||sample.error_kind||'失败');
    const dict={timeout:'超时',dns:'DNS 解析失败',connect:'连接失败',tls:'TLS 握手失败',http:'HTTP 响应异常',http_status:'HTTP 状态不符合预期',http_error:'HTTP 响应异常',read_timeout:'读取超时',network_error:'网络连接失败',connection_error:'连接失败',tls_error:'TLS 握手失败',forbidden_or_region:'访问受限或地区限制',wrong_length:'响应长度异常',encoded_body:'响应编码异常',ssl_error:'TLS 握手失败',bad_body:'响应内容异常',network:'网络异常',network_unavailable:'网络不可用',cancelled:'已取消',interrupted:'采样中断',curl_error:'传输异常',fail:'访问失败',failed:'访问失败',error:'访问失败',blocked:'访问受限',rate_limited:'服务限流',challenge:'服务验证'};
    if(Number(sample.http)===429)return '服务限流';
    if(Number(sample.http)===403)return '访问受限（403）';
    return dict[r.toLowerCase()]||r.slice(0,96);
  }
  function samplesFor(data,site){return (Array.isArray(data.samples)?data.samples:[]).filter(s=>s.site===site||(site==='download'&&s.kind==='download'));}
  const coord=s=>num(first(s.slot,s.round_id));
  function timelines(data,site){
    const ss=samplesFor(data,site), slots=(data.slots||[]).filter(s=>!s.kind||['site','sites','site_probe','sample','latency'].includes(s.kind)).slice().sort((a,b)=>(coord(a)??0)-(coord(b)??0));
    const seen=new Map(ss.filter(s=>present(coord(s))&&s.valid_round!==false&&s.included_in_score!==false).map(s=>[coord(s),s]));
    let groups=[];
    if(slots.length){
      // Group dense histories into chronological buckets. Empty/unsampled slots remain visible.
      const groupSize=Math.max(1,Math.ceil(slots.length/144));
      for(let i=0;i<slots.length;i+=groupSize){
        const batch=slots.slice(i,i+groupSize);
        const same=batch.map(s=>seen.get(coord(s))||ss.find(x=>x.round_id===s.round_id&&s.round_id!==null&&s.round_id!==undefined));
        const states=same.map(sampleState);
        const k=states.includes('fail')?'fail':states.includes('reject')?'reject':states.every(s=>s==='ok')?'ok':states.includes('ok')?'partial':'missing';
        const start=first(batch[0]?.planned_utc,batch[0]?.actual_utc), end=first(batch.at(-1)?.planned_utc,batch.at(-1)?.actual_utc);
        groups.push({k,label:fmtDate(start,true)+(groupSize>1?' ~ '+fmtDate(end,true):'')+' · '+whole(states.filter(x=>x==='ok').length)+'/'+whole(states.length)+' 次可达'});
      }
    }else{
      const groupSize=Math.max(1,Math.ceil(ss.length/144));
      for(let i=0;i<ss.length;i+=groupSize){
        const batch=ss.slice(i,i+groupSize), statuses=batch.map(sampleState);
        const k=statuses.includes('fail')?'fail':statuses.includes('reject')?'reject':statuses.every(s=>s==='ok')?'ok':statuses.includes('ok')?'partial':'missing';
        groups.push({k,label:fmtDate(batch[0].stamp,true)+' · '+whole(statuses.filter(x=>x==='ok').length)+'/'+whole(statuses.length)+' 次可达'});
      }
    }
    if(!groups.length)return '<p class="chart-empty">暂无时间轴记录</p>';
    return '<div class="timeline" style="grid-template-columns:repeat('+groups.length+',minmax(0,1fr))" aria-label="'+esc(SITES[site])+' 采样时间轴">'+groups.map(g=>'<span class="sample-dot '+g.k+'" title="'+esc(g.label)+'" aria-label="'+esc(g.label)+'"></span>').join('')+'</div><div class="timeline-legend"><span><i class="legend-color ok"></i>可达</span><span><i class="legend-color fail"></i>失败</span><span><i class="legend-color reject"></i>受限</span><span><i class="legend-color partial"></i>部分可达</span><span><i class="legend-color"></i>缺测</span></div>';
  }
  function chart(samples){
    const s=samples.filter(v=>dt(v.stamp)!==null).sort((a,b)=>dt(a.stamp)-dt(b.stamp));
    const values=s.filter(v=>sampleState(v)==='ok'&&present(v.ms));
    if(values.length<2)return '<p class="chart-empty">至少需要两次有效采样才能展示延迟趋势。</p>';
    const minT=dt(s[0].stamp),maxT=dt(s.at(-1).stamp), maxY=Math.max(1,...values.map(v=>Number(v.ms)));
    const x=v=>35+(dt(v.stamp)-minT)/Math.max(1,maxT-minT)*560;
    const y=v=>92-Math.max(0,Number(v.ms))/maxY*75;
    let path='', prev=null;const dots=[];
    for(const v of s){
      if(sampleState(v)!=='ok'||!present(v.ms)){prev=null;continue;}
      const sameRun=prev&&(coord(v)===null||coord(prev)===null||coord(v)-coord(prev)<=1);
      const xy=x(v).toFixed(2)+' '+y(v).toFixed(2);
      path+=(sameRun?'L':'M')+xy+' ';
      if(s.length<100)dots.push('<circle class="chart-point" cx="'+x(v).toFixed(2)+'" cy="'+y(v).toFixed(2)+'" r="2"><title>'+esc(fmtDate(v.stamp,true)+' · '+millis(v.ms))+'</title></circle>');
      prev=v;
    }
    return '<svg class="chart" viewBox="0 0 610 113" role="img" aria-label="成功访问的 HTTPS 延迟时间走势，缺测不记零"><line class="chart-axis" x1="35" y1="17" x2="595" y2="17"/><line class="chart-axis" x1="35" y1="54" x2="595" y2="54"/><line class="chart-axis" x1="35" y1="92" x2="595" y2="92"/><text x="32" y="20" text-anchor="end" class="chart-label">'+whole(maxY)+'</text><text x="32" y="95" text-anchor="end" class="chart-label">0</text><text x="35" y="108" class="chart-label">'+esc(fmtDate(s[0].stamp,true))+'</text><text x="595" y="108" text-anchor="end" class="chart-label">'+esc(fmtDate(s.at(-1).stamp,true))+'</text><path class="chart-line" d="'+path+'"/>'+dots.join('')+'</svg>';
  }
  function stat(k,v){return '<div><small>'+esc(k)+'</small><b>'+esc(v)+'</b></div>';}
  function siteDetail(n,data,s){
    const met=n.metrics?.[s], su=siteMetric(n,s,'success_pct');
    const samples=samplesFor(data,s);
    return '<div class="site-block"><div class="site-heading"><strong>'+SITES[s]+'</strong><span class="metric-main '+pctClass(su)+'">'+percent(su)+(present(met?.attempts)?' · '+whole(met.attempts)+' 次':'')+'</span></div>'+
      '<div class="site-stats">'+[['P50',millis(siteMetric(n,s,'p50'))],['P95',millis(siteMetric(n,s,'p95'))],['P99',millis(siteMetric(n,s,'p99'))],['抖动',millis(siteMetric(n,s,'jitter'))]].map(([k,v])=>stat(k,v)).join('')+'</div>'+
      timelines(data,s)+chart(samples)+
      '<p class="helper">连接 P50 '+millis(siteMetric(n,s,'connect'))+' · 首字节 P50 '+millis(siteMetric(n,s,'ttfb'))+'</p></div>';
  }
  function records(samples,kind,all=false){
    const recent=samples.slice().reverse(), displayed=all?recent.slice(12):recent.slice(0,12);
    if(!displayed.length)return '<div class="record-list"><p class="empty">暂无'+(kind==='download'?'下载记录':'失败记录')+'</p></div>';
    const rows=displayed.map(s=>{
      const ok=sampleState(s)==='ok', host=SITES[s.site]||'下载测速';
      const http=present(s.http)?'HTTP '+whole(s.http):'';
      const detail=kind==='download'?(sampleState(s)==='missing'?'未执行':ok?(present(s.bytes)?nfmt(s.bytes/MIB,2)+' MiB':'完成'):reason(s)):reason(s);
      const value=kind==='download'?(ok?speed(s.mbps):'—'):(present(s.ms)?millis(s.ms):'—');
      return '<div class="record"><time>'+esc(fmtDate(first(s.stamp,s.planned_utc)))+'</time><div><b>'+esc(host)+' · '+esc(detail)+'</b><small>'+esc(http+(present(s.connect_ms)?' · 连接 '+millis(s.connect_ms):'')+(present(s.ttfb)?' · 首字节 '+millis(s.ttfb):''))+'</small></div><span class="record-val">'+esc(value)+'</span></div>';
    }).join('');
    return '<div class="record-list">'+rows+'</div>';
  }
  function renderDetail(data,fallback){
    const n={...fallback,...data,...(data.node&&typeof data.node==='object'?data.node:{})}; if(typeof data.node==='object')n.node=first(data.node.name,data.node.node,fallback?.name);
    $('node-title').textContent=nameOf(n);$('node-subtitle').textContent=jobName(data.job||state.job)+' · '+(scored(n)?'已评分':'样本不足或尚未完成');
    const failures=(data.samples||[]).filter(s=>s.site!=='download'&&s.kind!=='download'&&['fail','reject'].includes(sampleState(s))).sort((a,b)=>(dt(a.stamp)??0)-(dt(b.stamp)??0));
    const downloads=samplesFor(data,'download').slice().sort((a,b)=>(dt(a.stamp)??0)-(dt(b.stamp)??0));
    const comps=Array.isArray(n.score_components)?n.score_components:[];
    const chosen=data.job?.config?.sites||n.selected_sites||['google','openai']; const icmp=Array.isArray(data.endpoint_probes)?data.endpoint_probes:[];
    $('node-content').innerHTML='<div class="detail-summary">'+[
      ['综合评分',nfmt(n.score,1)],['采样覆盖',percent(n.coverage_pct)],['下载中位',speed(downMetric(n))]
    ].map(([k,v])=>'<div class="detail-kpi"><small>'+esc(k)+'</small><strong>'+esc(v)+'</strong></div>').join('')+'</div>'+
    '<section class="detail-group"><h3>评分依据</h3><p class="helper">置信度 '+percent(n.confidence_pct)+' · 最长连续失败 '+whole(n.max_failure_streak)+' 轮 · 已有样本 '+whole(first(n.rounds,n.download_attempts))+'/'+whole(n.expected_rounds)+' 轮</p>'+
    (comps.length?'<div class="record-list">'+comps.map(c=>'<div class="record"><b>'+esc(c.label||c.key)+'</b><div><b>'+esc(c.available===false?'未评估':nfmt(c.value,1))+'</b><small>'+esc((present(c.effective_weight)?'有效权重 '+percent(c.effective_weight)+' · ':'')+String(c.explanation||'').slice(0,240))+'</small></div><span class="record-val">'+(c.available===false?'—':esc(nfmt(first(c.contribution,c.weighted),2)))+'</span></div>').join('')+'</div>':'<p class="helper">还没有充分样本用于拆分评分。</p>')+'</section>'+
    '<section class="detail-group"><h3>站点访问与延迟趋势</h3>'+Object.keys(SITES).filter(s=>chosen.includes(s)).map(s=>siteDetail(n,data,s)).join('')+'<p class="helper">时间轴单位为采样轮次；缺测不记作成功或失败，延迟仅统计满足响应条件的请求。</p></section>'+
    '<section class="detail-group"><h3>失败记录 <span class="count">'+failures.length+'</span></h3>'+records(failures,'failure')+(failures.length>12?'<details><summary>查看其余 '+(failures.length-12)+' 条记录</summary>'+records(failures,'failure',true)+'</details>':'')+'</section>'+
    '<section class="detail-group"><h3>下载测速 <span class="count">'+downloads.length+'</span></h3><p class="helper">速度中位 '+speed(downMetric(n))+' · 波动 '+percent(n.download_volatility_pct)+'；未执行不计为零。</p>'+records(downloads,'download')+(downloads.length>12?'<details><summary>查看其余 '+(downloads.length-12)+' 条记录</summary>'+records(downloads,'download',true)+'</details>':'')+'</section>'+
    '<section class="detail-group"><h3>节点入口 ICMP（独立参考）</h3><div class="site-stats">'+[['有效丢包率',percent(n.icmp_loss_pct)],['平均 RTT',millis(n.icmp_rtt_avg_ms)],['抖动',millis(n.icmp_jitter_ms)],['有效记录',present(n.icmp_samples)?whole(n.icmp_samples):'—']].map(([k,v])=>stat(k,v)).join('')+'</div><p class="helper">'+(!icmp.length?'暂无独立入口探测记录。':'此项只测设备到入口，'+whole(icmp.length)+' 条记录。')+' 不代表代理后的 Google/OpenAI 真实可达性，也不计入业务评分。</p></section>'+
    '<p class="footnote">OpenAI 仅验证 API 网关可达性；HTTPS 失败率不是网络层 ICMP 丢包率。时间均为北京时间。</p>';
  }
  async function openDetail(nodeId){
    const job=state.job, n=state.rows.find(r=>idOf(r)===nodeId);if(!job||!nodeId)return;
    const seq=++state.detailSeq;
    $('node-title').textContent=nameOf(n||{id:nodeId});$('node-subtitle').textContent=jobName(job);$('node-content').innerHTML='<p class="muted">正在加载节点记录…</p>';
    if(!$('node-dialog').open)$('node-dialog').showModal();
    try{
      const data=await api('/api/jobs/'+encodeURIComponent(job.id)+'/nodes/'+encodeURIComponent(nodeId));
      if(seq===state.detailSeq&&$('node-dialog').open)renderDetail(data,n);
    }catch(e){if(seq===state.detailSeq&&$('node-dialog').open)$('node-content').innerHTML='<div class="form-warning error">详情加载失败：'+esc(e.message)+'</div>';}
  }
  function showError(id,message){$(id).hidden=!message;$(id).textContent=message||'';}
  function inventory(){return Array.isArray(state.status?.inventory)?state.status.inventory:[];}
  function inventoryRender(){
    const rows=inventory(), q=$('inventory-search').value.trim().toLowerCase();
    const shown=rows.filter(n=>nameOf(n).toLowerCase().includes(q));
    $('node-select').innerHTML=shown.length?shown.map(n=>'<label class="node-choice"><input type="checkbox" data-inventory="'+esc(idOf(n))+'" '+(state.selection.has(idOf(n))?'checked':'')+'><span>'+esc(nameOf(n))+'</span><small>'+ (present(n.factor)?esc(nfmt(n.factor,2))+'×':'')+'</small></label>').join(''):'<p class="history-empty">无匹配节点</p>';
    $('select-all').checked=rows.length>0&&state.selection.size===rows.length;$('select-all').indeterminate=state.selection.size>0&&state.selection.size<rows.length;
    $('selected-count').textContent=state.selection.size+' / '+rows.length;
    estimate();
  }
  function configFromForm(){
    const f=$('task-form').elements;
    return {
      name:f.name.value.trim(),interval_minutes:Number(f.interval_minutes.value),duration_hours:Number(f.duration_hours.value),
      download_interval_minutes:Number(f.download_interval_minutes.value),download_bytes:Math.round(Number(f.download_mib.value)*MIB),
      download_budget_mib:Number(f.download_budget_mib.value),download_nodes_per_round:Number(f.download_nodes_per_round.value),
      node_ids:Array.from(state.selection),sites:['google','openai']
    };
  }
  function estimate(){
    const c=configFromForm();
    const rounds=c.interval_minutes>0&&c.duration_hours>0?Math.ceil(c.duration_hours*60/c.interval_minutes):0;
    const downRounds=c.download_interval_minutes>0&&c.duration_hours>0?Math.ceil(c.duration_hours*60/c.download_interval_minutes):0;
    const selected=inventory().filter(n=>state.selection.has(idOf(n)));
    const maxFactor=Math.max(1,...selected.map(n=>num(n.factor)??1));
    const attempts=downRounds*Math.min(Math.max(0,c.download_nodes_per_round),selected.length);
    const cost=attempts*c.download_bytes/MIB*maxFactor;
    const bounded=Math.min(cost,Math.max(0,c.download_budget_mib));
    $('estimate').textContent='预计 '+whole(rounds)+' 轮 · '+whole(rounds*c.node_ids.length*2)+' 次站点请求 · 下载计费预估上限 '+nfmt(bounded,1)+' MiB'+(cost>c.download_budget_mib?'（受预算限制）':'');
  }
  function openCreate(){
    if(!state.status?.write_enabled)return;
    const f=$('task-form');f.reset();f.elements.name.value='24 小时稳定性测试';f.elements.token.value='';
    $('inventory-search').value='';state.selection=new Set(inventory().map(idOf));
    const blocked=(state.status.jobs||[]).some(activeJob);
    $('active-warning').hidden=!blocked;$('submit-task').disabled=blocked;
    showError('create-error','');inventoryRender();$('task-dialog').showModal();
  }
  function validateConfig(c){
    if(!c.name||c.name.length>100)return '请输入 1–100 字的任务名称。';
    if(!Number.isInteger(c.interval_minutes)||c.interval_minutes<5||c.interval_minutes>1440)return '站点间隔需要在 5–1440 分钟内。';
    if(!Number.isInteger(c.duration_hours)||c.duration_hours<1||c.duration_hours>168)return '测试时长需为 1–168 小时。';
    if(!Number.isInteger(c.download_interval_minutes)||c.download_interval_minutes<0||c.download_interval_minutes>1440||(c.download_interval_minutes>0&&c.download_interval_minutes<10))return '下载间隔可设为 0（关闭），否则应在 10–1440 分钟内。';
    if(!Number.isInteger(c.download_bytes)||c.download_bytes<256*1024||c.download_bytes>16*MIB)return '单次下载大小需为 0.25–16 MiB。';
    if(!Number.isInteger(c.download_nodes_per_round)||c.download_nodes_per_round<1||c.download_nodes_per_round>8)return '每轮下载节点数量需为 1–8。';
    if(!Number.isInteger(c.download_budget_mib)||c.download_budget_mib<0||c.download_budget_mib>4096)return '下载预算需为 0–4096 MiB。';
    if(!c.node_ids.length)return '请至少选择一个测试节点。';
    if(c.node_ids.length*c.sites.length/2>=c.interval_minutes*60)return '当前节点数量太多，预计无法在采样间隔内完成检测。请延长间隔。';
    return null;
  }
  async function startTask(e){
    e.preventDefault();const f=$('task-form'),c=configFromForm(),token=f.elements.token.value;
    if((state.status?.jobs||[]).some(activeJob)){showError('create-error','已有任务等待或运行中，不能重叠。');return;}
    const err=validateConfig(c);
    if(err||!token){showError('create-error',err||'请输入管理令牌。');return;}
    $('submit-task').disabled=true;showError('create-error','');f.elements.token.value='';
    try{
      const data=await api('/api/jobs',{method:'POST',headers:{'Content-Type':'application/json',Authorization:'Bearer '+token},body:JSON.stringify(c)});
      $('task-dialog').close();
      state.pinned=false;state.selected=first(data?.id,data?.job?.id)||null;showPage('overview');await refresh();
    }catch(ex){showError('create-error','创建失败：'+ex.message);}
    finally{$('submit-task').disabled=false;}
  }
  async function stopTask(e){
    e.preventDefault();const f=$('stop-form'),token=f.elements.token.value,j=state.job;
    if(!j||j.is_baseline||!activeJob(j))return;
    if(!token){showError('stop-error','请输入管理令牌。');return;}
    $('submit-stop').disabled=true;f.elements.token.value='';showError('stop-error','');
    try{
      await api('/api/jobs/'+encodeURIComponent(j.id)+'/stop',{method:'POST',headers:{'Content-Type':'application/json',Authorization:'Bearer '+token},body:'{}'});
      $('stop-dialog').close();await refresh();
    }catch(ex){showError('stop-error','停止失败：'+ex.message);}
    finally{$('submit-stop').disabled=false;}
  }
  function init(){
    $('current-nav').addEventListener('click',()=>{state.pinned=false;state.expanded=false;state.selected=state.status?.active_id||null;showPage('overview');refresh();});
    $('history-nav').addEventListener('click',()=>showPage('history'));
    $('history-list').addEventListener('click',e=>{const b=e.target.closest('[data-job]');if(!b)return;state.pinned=true;state.selected=b.dataset.job;state.expanded=false;showPage('overview');refresh();});
    $('refresh').addEventListener('click',refresh);
    $('ranking-mode').addEventListener('click',e=>{const b=e.target.closest('[data-mode]');if(!b)return;state.mode=b.dataset.mode;for(const x of $('ranking-mode').querySelectorAll('button')){const sel=x===b;x.classList.toggle('selected',sel);x.setAttribute('aria-pressed',String(sel));}renderRank();});
    $('search').addEventListener('input',renderRank);
    $('show-all').addEventListener('click',()=>{state.expanded=!state.expanded;renderRank();});
    $('export-button').addEventListener('click',()=>{if(state.job){const kind=$('export-kind').value;if(['rank','samples','endpoint'].includes(kind))window.location.href='/api/jobs/'+encodeURIComponent(state.job.id)+'/export.csv?kind='+kind;}});
    $('rank-body').addEventListener('click',e=>{const b=e.target.closest('[data-detail]');if(b){openDetail(b.dataset.detail);return;}const row=e.target.closest('[data-node-id]');if(row&&!window.getSelection()?.toString())openDetail(row.dataset.nodeId);});
    $('recommend-detail').addEventListener('click',e=>openDetail(e.currentTarget.dataset.nodeId));
    $('create-task').addEventListener('click',openCreate);
    $('stop-task').addEventListener('click',()=>{$('stop-form').reset();showError('stop-error','');$('stop-dialog').showModal();});
    $('task-form').addEventListener('submit',startTask);$('task-form').addEventListener('input',estimate);
    $('stop-form').addEventListener('submit',stopTask);
    $('node-select').addEventListener('change',e=>{const id=e.target.dataset.inventory;if(!id)return;e.target.checked?state.selection.add(id):state.selection.delete(id);inventoryRender();});
    $('select-all').addEventListener('change',e=>{state.selection=e.target.checked?new Set(inventory().map(idOf)):new Set();inventoryRender();});
    $('inventory-search').addEventListener('input',inventoryRender);
    document.querySelectorAll('[data-close]').forEach(b=>b.addEventListener('click',()=>$(b.dataset.close).close()));
    $('task-dialog').addEventListener('close',()=>{$('task-form').elements.token.value='';});
    $('stop-dialog').addEventListener('close',()=>{$('stop-form').elements.token.value='';});
    $('node-dialog').addEventListener('close',()=>state.detailSeq++);
    refresh();setInterval(()=>{if(!document.hidden)refresh();},30000);
  }
  if(typeof module==='object'&&module.exports)module.exports={num,percent,millis,speed,siteMetric,compare,scored,sampleState,reason,validateConfig,chart,timelines,esc};
  else init();
})();
