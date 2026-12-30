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
  function coverageOf(n){
    const observed=first(n.elapsed_slots,n.observed_slots,n.expected_rounds);
    return {valid:first(n.scored_rounds,n.rounds,n.download_attempts),observed,
      pct:first(n.elapsed_coverage_pct,n.observed_coverage_pct,n.coverage_pct),
      planned:n.planned_slots, progress:n.schedule_progress_pct};
  }
  function scheduleLabel(item,legacy=false){
    if(!item||item.state==='none')return '—';
    if(item.state==='running')return legacy?'本轮进行中 · 按候选轮换':'采样中';
    return (item.state==='due'?'待执行 ':'')+fmtDate(item.planned_utc,true);
  }
  function renderCampaign(){
    const j=state.job;
    if(!j){
      $('task-title').textContent='暂无测试任务';$('task-subtitle').textContent='新建独立测试，持续采样节点质量。';$('task-status').className='badge neutral';$('task-status').textContent='尚未开始';$('progress-section').hidden=true;$('campaign-meta').innerHTML='';$('campaign-settings').hidden=true;$('next-schedule').hidden=true;$('stop-task').hidden=true;return;
    }
    const c=j.config||{},slots=j.slots||{}, planned=plannedFor(j);
    const completed=num(slots.complete)??num(slots.completed)??0;
    const observed=Object.entries(slots).reduce((a,[k,v])=>a+((['running','queued','pending'].includes(k))?0:(num(v)??0)),0);
    const errors=Math.max(0,observed-completed);
    const elapsed=Math.min(planned??Infinity,Math.max(observed,num(j.elapsed_slots)??0));
    const p=planned>0?Math.min(100,Math.max(0,elapsed/planned*100)):0;
    const isCurrent=j.id===state.status?.active_id&&activeJob(j);
    $('task-title').textContent=jobName(j);
    $('task-subtitle').textContent=(isCurrent?'当前测试':j.id===state.status?.active_id?'最近结束':'历史记录')+' · '+(totalNodes(j)===null?'节点数量待加载':whole(totalNodes(j))+' 个节点')+(j.is_baseline?' · 旧版轮换':'')+' · '+(present(c.duration_hours)?whole(c.duration_hours)+' 小时':'时长待确认');
    let status=labels[j.status]||['状态未知','neutral'];
    $('task-status').className='badge '+status[1];$('task-status').textContent=status[0];
    $('stop-task').hidden=!state.status?.write_enabled||!activeJob(j)||j.is_baseline||j.status==='stopping';
    $('progress-section').hidden=planned===null||planned===0;
    $('progress-caption').textContent='站点采样进度';
    $('progress-amount').textContent=whole(elapsed)+' / '+whole(planned)+' 轮';
    $('progress-bar').style.width=p+'%';
    $('progress-notes').innerHTML='<span>已到期 '+whole(elapsed)+' · 轮次完成 '+whole(completed)+(errors?' · 其他 '+whole(errors):'')+'</span><span>'+ (j.status==='completed'?'计划已结束':nfmt(p,1)+'%')+'</span>';
    const entries=[
      ['站点采样',present(c.interval_minutes)?nfmt(c.interval_minutes,1)+' 分钟/轮':'—'],
      ['下载测速',Number(c.download_interval_minutes)===0?'已关闭':present(c.download_interval_minutes)?nfmt(c.download_interval_minutes,1)+' 分钟/批（节点轮换）':'—'],
      ['单次载荷',present(c.download_bytes)?nfmt(c.download_bytes/MIB,2)+' MiB':'—'],
      ['下载预算',present(c.download_budget_mib)?nfmt(c.download_budget_mib,1)+' MiB（倍率折算）':'—'],
      ['开始时间',fmtDate(first(j.start,j.started_utc),true)],
      ['计划结束',fmtDate(j.end,true)]
    ];
    if(c.download_changed_utc)entries.push(['测速间隔调整于',fmtDate(c.download_changed_utc,true)]);
    const sch=j.next_schedule||{};
    const next=$('next-schedule');next.hidden=!(activeJob(j)&&j.status==='running');
    next.innerHTML='<span><b>下次网站</b> '+esc(scheduleLabel(sch.sites))+'</span><span><b>下次下载批次</b> '+esc(Number(c.download_interval_minutes)===0?'已关闭':scheduleLabel(sch.download,j.is_baseline))+'</span>';
    $('campaign-settings').hidden=false;
    $('campaign-meta').innerHTML=entries.map(([k,v])=>'<div><small>'+esc(k)+'</small><strong>'+esc(v)+'</strong></div>').join('');
  }
  const downloadReady=n=>present(downMetric(n))&&Number(n.download_samples)>=3;
  const modeRanked=(n,mode)=>mode==='download'?downloadReady(n):mode==='openai'?scored(n)&&present(siteMetric(n,'openai','success_pct')):scored(n);
  function compare(mode,a,b){
    const grp=n=>modeRanked(n,mode)?2:mode==='download'?present(downMetric(n))?1:0:eligible(n)?1:0;
    const ga=grp(a),gb=grp(b);
    if(ga!==gb)return gb-ga;
    if(ga!==2)return nameOf(a).localeCompare(nameOf(b),'zh-CN');
    const val=(n,k)=>num(k(n))??-Infinity;
    const descending=k=>val(b,k)-val(a,k);
    const ascending=k=>(num(k(a))??Infinity)-(num(k(b))??Infinity);
    const res=mode==='openai'?(descending(n=>siteMetric(n,'openai','success_pct'))||ascending(n=>siteMetric(n,'openai','p95'))||descending(n=>coverageOf(n).pct)):
      mode==='download'?(descending(downMetric)||descending(n=>n.download_samples)):
      (descending(n=>n.score)||descending(n=>n.fast_success_pct)||ascending(n=>n.worst_site_p95_ms));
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
    if(present(coverageOf(rec).pct))hints.push('已结算覆盖 '+percent(coverageOf(rec).pct));
    if(present(rec.max_failure_streak))hints.push('最长连续失败 '+whole(rec.max_failure_streak)+' 轮');
    if(present(rec.fast_success_pct))hints.push('快速可达 '+percent(rec.fast_success_pct));
    if(present(rec.score))hints.push('综合 '+nfmt(rec.score,1)+' 分');
    $('recommend-text').textContent=hints.join(' · ')||'当前满足评分条件的样本中综合得分最高';
    $('recommend-detail').hidden=false;$('recommend-detail').dataset.nodeId=idOf(rec);
  }
  function latencyText(n,s,k){
    const m=n.metrics?.[s]?.total;
    const label=k.toUpperCase()+' '+millis(siteMetric(n,s,k));
    const reliable=m?.[k+'_reliable'];
    return label+(reliable===false&&present(siteMetric(n,s,k))?'（参考）':'');
  }
  function siteCell(n,s){
    const pct=siteMetric(n,s,'success_pct'),m=n.metrics?.[s],attempts=first(m?.attempts,n[s+'_attempts']);
    const counts=present(m?.ok)&&present(attempts)?whole(m.ok)+'/'+whole(attempts):present(attempts)?whole(attempts)+' 次':'';
    return '<span class="metric-main '+pctClass(pct)+'">'+percent(pct)+'</span><span class="metric-count">'+esc(counts)+'</span><span class="cell-sub">'+esc(latencyText(n,s,'p95'))+'</span>';
  }
  function renderRank(){
    const query=$('search').value.trim().toLowerCase();
    const sorted=state.rows.slice().sort((a,b)=>compare(state.mode,a,b));
    let place=0;
    const ranked=sorted.map(n=>({n,rank:modeRanked(n,state.mode)?++place:null}));
    const matches=ranked.filter(({n})=>nameOf(n).toLowerCase().includes(query));
    const shown=state.expanded||query?matches:matches.slice(0,10);
    $('node-count').textContent=sorted.length?whole(sorted.length):'';
    if(!shown.length){
      $('rank-body').innerHTML='<tr><td colspan="8" class="empty-cell">'+(query?'未找到匹配节点':state.job?'还没有可展示的采样记录':'暂无测试数据')+'</td></tr>';
    }else{
      $('rank-body').innerHTML=shown.map(({n,rank})=>{
        const nid=esc(idOf(n)),valid=scored(n),d=downMetric(n),cov=coverageOf(n);
        const rankHtml=rank!==null?'<span class="'+(rank<=3?'rank-top':'rank-number')+'">'+rank+'</span>':'<span class="rank-number">—</span>';
        const ds=first(n.download_samples,n.metrics?.download?.samples);
        const attempts=first(n.download_attempts,n.metrics?.download?.attempts);
        const downNote=present(ds)?whole(ds)+'/'+whole(attempts)+' 次成功'+(Number(ds)<3&&Number(ds)>0?' · 参考':''):'未测量';
        const score=valid?nfmt(n.score,1):'—';
        const sampleLabel=valid?'证据充足':eligible(n)?'待达标':'待采样';
        return '<tr class="rank-row" data-node-id="'+nid+'"><td>'+rankHtml+'</td><td><button type="button" data-detail="'+nid+'" class="node-button node-label">'+esc(nameOf(n))+'</button><span class="cell-sub">'+(present(n.factor)&&Number(n.factor)!==1?'流量 '+nfmt(n.factor,2)+'×':'')+'</span></td>'+
          '<td><span class="score '+(!valid?'na':'')+'">'+score+'</span><span class="score-sub">'+sampleLabel+'</span></td>'+
          '<td data-label="Google">'+siteCell(n,'google')+'</td><td data-label="OpenAI API">'+siteCell(n,'openai')+'</td>'+
          '<td data-label="下载"><span class="metric-main">'+speed(d)+'</span><span class="cell-sub">'+downNote+'</span></td>'+
          '<td data-label="采样覆盖"><span class="metric-main">'+percent(cov.pct)+'</span><span class="cell-sub">'+esc(whole(cov.valid)+'/'+whole(cov.observed)+' 轮')+'</span></td>'+
          '<td><button class="arrow" type="button" data-detail="'+nid+'" aria-label="查看 '+esc(nameOf(n))+' 详情">›</button></td></tr>';
      }).join('');
    }
    $('ranking-summary').textContent=matches.length?'显示 '+shown.length+' / '+matches.length+' 个节点 · '+(state.mode==='download'?'测速达标 ':'证据充足 ')+place+' 个':'暂无可展示节点';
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
    if(!sample||sample.valid_round===false)return 'missing';
    const s=String(sample.status||'').toLowerCase();
    if(['ok','success','reachable','pass'].includes(s))return 'ok';
    if(['reserved','skipped','missing','not_run','not_tested','not_attempted','budget','budget_exhausted','budget_skipped','not_scheduled','disabled','pending','wifi_unavailable','missed','interrupted','invalid','running','cancelled'].includes(s))return 'missing';
    const h=num(sample.http),err=String(sample.error_kind||'').toLowerCase();
    if((h!==null&&[403,429].includes(h))||['http_403','http_429','forbidden_or_region','rate_limited','blocked','challenge'].includes(s)||/reject|rate.limit|blocked|challenge/.test(err))return 'reject';
    return 'fail';
  }
  function reason(sample){
    const ok=sampleState(sample)==='ok';
    if(ok)return sample.site==='openai'?'网关可达':'访问成功';
    if(sampleState(sample)==='missing')return sample.valid_round===false?'无效轮次（不计分）':({reserved:'预算已预留但未完成',budget_exhausted:'预算不足',budget_skipped:'预算不足',wifi_unavailable:'本机 Wi-Fi 不可用',missed:'错过计划时段',interrupted:'轮次中断',invalid:'无效轮次',cancelled:'已取消'})[sample.status]||'未测量';
    const detail=String(sample.error_kind||'');
    const r=String(sample.status||'失败');
    const dict={timeout:'超时',dns:'DNS 解析失败',connect:'连接失败',tls:'TLS 握手失败',http:'HTTP 响应异常',http_status:'HTTP 状态不符合预期',http_error:'HTTP 响应异常',read_timeout:'读取超时',network_error:'网络连接失败',connection_error:'连接失败',tls_error:'TLS 握手失败',forbidden_or_region:'访问受限或地区限制',wrong_length:'响应长度异常',encoded_body:'响应编码异常',ssl_error:'TLS 握手失败',bad_body:'响应内容异常',network:'网络异常',network_unavailable:'网络不可用',cancelled:'已取消',interrupted:'采样中断',curl_error:'传输异常',fail:'访问失败',failed:'访问失败',error:'访问失败',blocked:'访问受限',rate_limited:'服务限流',challenge:'服务验证'};
    if(Number(sample.http)===429||['http_429','rate_limited'].includes(r))return '服务限流（429）';
    if(Number(sample.http)===403||['http_403','forbidden_or_region'].includes(r))return '访问受限（403）';
    if(/^http_[0-9]{3}$/.test(r))return 'HTTP '+r.slice(5)+' 响应异常';
    return dict[r.toLowerCase()]||dict[detail.toLowerCase()]||'其他请求异常';
  }
  function samplesFor(data,site){return (Array.isArray(data.samples)?data.samples:[]).filter(s=>s.site===site||(site==='download'&&s.kind==='download'));}
  const coord=s=>num(first(s.slot,s.round_id));
  function timelines(data,site){
    const ss=samplesFor(data,site), slots=(data.slots||[]).filter(s=>!s.kind||['site','sites','site_probe','sample','latency'].includes(s.kind)).slice().sort((a,b)=>(coord(a)??0)-(coord(b)??0));
    const seen=new Map(ss.filter(s=>present(coord(s))&&s.valid_round!==false).map(s=>[coord(s),s]));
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
      '<div class="site-stats">'+[['P50',millis(siteMetric(n,s,'p50'))],['P95',latencyText(n,s,'p95').replace('P95 ', '')],['P99',latencyText(n,s,'p99').replace('P99 ', '')],['抖动',millis(siteMetric(n,s,'jitter'))]].map(([k,v])=>stat(k,v)).join('')+'</div>'+
      timelines(data,s)+chart(samples)+
      '<p class="helper">代理连接 P50 '+millis(siteMetric(n,s,'connect'))+' · 响应头完成 P50 '+millis(siteMetric(n,s,'ttfb'))+'</p></div>';
  }
  function records(samples,kind,all=false){
    const recent=samples.slice().reverse(), displayed=all?recent.slice(12):recent.slice(0,12);
    if(!displayed.length)return '<div class="record-list"><p class="empty">暂无'+(kind==='download'?'下载记录':'失败记录')+'</p></div>';
    const rows=displayed.map(s=>{
      const ok=sampleState(s)==='ok', host=SITES[s.site]||'下载测速';
      const http=present(s.http)?'HTTP '+whole(s.http):'';
      const detail=kind==='download'?(sampleState(s)==='missing'?'未执行':ok?(present(s.bytes)?nfmt(s.bytes/MIB,2)+' MiB':'完成'):reason(s)):reason(s);
      const value=kind==='download'?(ok?speed(s.mbps):'—'):(present(s.ms)?millis(s.ms):'—');
      return '<div class="record"><time>'+esc(fmtDate(first(s.stamp,s.planned_utc)))+'</time><div><b>'+esc(host)+' · '+esc(detail)+'</b><small>'+esc(http+(s.included_in_score===false&&kind!=='download'?' · 未计分':'')+(present(s.connect_ms)?' · 代理连接 '+millis(s.connect_ms):'')+(present(s.ttfb)?' · 响应头完成 '+millis(s.ttfb):''))+'</small></div><span class="record-val">'+esc(value)+'</span></div>';
    }).join('');
    return '<div class="record-list">'+rows+'</div>';
  }
  function hourlyChart(rows){
    if(!Array.isArray(rows)||!rows.some(r=>Number(r.rounds)>0))return '<p class="chart-empty">暂无分时记录。</p>';
    return '<div class="hour-chart" aria-label="北京时间分时可达率">'+rows.map(r=>{
      const rounds=num(r.rounds)||0,p=num(r.success_pct),fast=num(r.fast_success_pct);
      const pct=p===null?0:Math.max(0,Math.min(100,p)),fp=fast===null?0:Math.max(0,Math.min(pct,fast));
      const hour=String(r.hour).padStart(2,'0');
      const label=hour+':00 '+(rounds?whole(r.ok)+'/'+whole(rounds)+' 轮可达 · '+whole(r.fast_ok)+' 轮快速':'未采样');
      return '<div title="'+esc(label)+'" aria-label="'+esc(label)+'"><span class="hour-bar '+(!rounds?'no-hour':'')+'" style="--reachable:'+pct+'%;--fast:'+fp+'%"></span><small>'+esc(hour)+'</small></div>';
    }).join('')+'</div><p class="helper">绿色为快速可达，浅绿为可达但较慢，橙色为失败；灰色无样本。按北京时间小时汇总，不代表连续在线。</p>';
  }
  function networkDiagnostics(data,n){
    const local=Array.isArray(data.local_baseline)?data.local_baseline:[], dns=Array.isArray(data.node_dns)?data.node_dns:[], icmp=Array.isArray(data.endpoint_probes)?data.endpoint_probes:[];
    const validLocal=local.filter(r=>r.valid_round!==false);
    const latest=validLocal.at(-1), dm=n.metrics?.dns;
    const localHtml=latest?'<div class="site-stats">'+[
      ['Wi-Fi 信号',present(latest.signal_pct)?percent(latest.signal_pct):present(latest.rssi_dbm)?whole(latest.rssi_dbm)+' dBm':'—'],
      ['链路速率',speed(latest.link_rate_mbps)],
      ['网关 RTT',millis(latest.gateway_rtt_ms)],
      ['网关丢包',percent(latest.gateway_loss_pct)],
      ['本机 DNS',millis(latest.dns_ms)],
      ['有效记录',whole(validLocal.length)]
    ].map(([k,v])=>stat(k,v)).join('')+'</div><p class="helper">最近有效记录 '+esc(fmtDate(latest.stamp))+'；链路速率不是实测下载速度。</p>':'<p class="helper">本任务无本机网络基线记录（旧任务可能未采集）。</p>';
    const dnsHtml=dns.length?'<div class="site-stats">'+[
      ['有效观察',whole(dm?.observations)],['成功率',percent(dm?.success_pct)],
      ['P50',millis(dm?.latency?.p50)],['P95',millis(dm?.latency?.p95)]
    ].map(([k,v])=>stat(k,v)).join('')+'</div>':'<p class="helper">暂无入口 DNS 记录。</p>';
    const lossNote=n.icmp_all_no_reply?'所有已发包样本无回复，可能屏蔽 ICMP；不能据此判定节点不可用。':'ICMP 仅反映本机到节点入口的直接路径，不计入业务评分。';
    const icmpHtml='<div class="site-stats">'+[
      ['入口未回包率',percent(n.icmp_loss_pct)],['发送 / 回复',present(n.icmp_tx)?whole(n.icmp_tx)+'/'+whole(n.icmp_rx):'—'],
      ['平均 RTT',millis(n.icmp_rtt_avg_ms)],['抖动',millis(n.icmp_jitter_ms)],
      ['探测轮次',whole(first(n.icmp_measured_samples,n.icmp_samples))],['无回复轮次',whole(n.icmp_no_reply_samples)]
    ].map(([k,v])=>stat(k,v)).join('')+'</div><p class="helper">'+esc(lossNote)+(icmp.length?'':' 暂无入口记录。')+'</p>';
    return '<details class="detail-group diagnostic-group"><summary>网络诊断 · 本机 Wi-Fi / DNS / 入口 ICMP</summary><h4>本机网络基线</h4>'+localHtml+'<p class="helper">网关不回 ICMP 不一定表示网络故障。基线异常不作为单个节点故障。</p><h4>节点入口 DNS</h4>'+dnsHtml+'<p class="helper">是本机解析节点入口地址，不是代理远端解析 Google/OpenAI。</p><h4>入口 ICMP</h4>'+icmpHtml+'</details>';
  }
  function renderDetail(data,fallback){
    const n={...fallback,...data,...(data.node&&typeof data.node==='object'?data.node:{})}; if(typeof data.node==='object')n.node=first(data.node.name,data.node.node,fallback?.name);
    const cov=coverageOf(n);
    $('node-title').textContent=nameOf(n);$('node-subtitle').textContent=jobName(data.job||state.job)+' · '+(scored(n)?'证据充足':'样本不足或尚未完成');
    const failures=(data.samples||[]).filter(s=>s.site!=='download'&&s.kind!=='download'&&['fail','reject'].includes(sampleState(s))).sort((a,b)=>(dt(a.stamp)??0)-(dt(b.stamp)??0));
    const downloads=samplesFor(data,'download').slice().sort((a,b)=>(dt(a.stamp)??0)-(dt(b.stamp)??0));
    const comps=Array.isArray(n.score_components)?n.score_components:[];
    const chosen=data.job?.config?.sites||n.selected_sites||['google','openai'];
    const categories=Array.isArray(n.failures)?n.failures.filter(c=>c.site!=='download'):[];
    const categoryHtml=categories.length?'<div class="error-chips">'+categories.map(c=>'<span>'+esc((SITES[c.site]||'下载')+' · '+reason({status:c.status,site:c.site})+' '+whole(c.count)+' 次')+'</span>').join('')+'</div>':'';
    const details=Number(n.score_version)>=2?'综合评分 = 70% × 所选站点同轮全部可达率 + 30% × 同轮全部快速可达率（各站≤ '+whole(n.fast_threshold_ms||2000)+' ms）。下载、倍率及 ICMP 不扣业务分。':'旧评分口径，勿与新版直接比较。';
    $('node-content').innerHTML='<div class="detail-summary">'+[
      ['综合评分',scored(n)?nfmt(n.score,1):'待达标'],['本轮覆盖',whole(cov.valid)+'/'+whole(cov.observed)],['快速可达',percent(n.fast_success_pct)]
    ].map(([k,v])=>'<div class="detail-kpi"><small>'+esc(k)+'</small><strong>'+esc(v)+'</strong></div>').join('')+'</div>'+
    '<section class="detail-group"><h3>评分依据</h3><p class="helper">'+esc(details)+'</p><p class="helper">评分版本 '+esc(whole(n.score_version))+' · '+esc(whole(cov.valid))+' 个有效计分轮次 / 全程 '+esc(whole(cov.planned))+' 轮 · 已到期覆盖 '+esc(percent(cov.pct))+' · 实测跨度 '+esc(nfmt(n.sample_hours,1))+' 小时 · 最长连续失败 '+esc(whole(n.max_failure_streak))+' 轮。'+(scored(n)?'':'暂无正式排名，观察结果不代表长期稳定。')+'</p>'+
    (scored(n)&&comps.length?'<div class="record-list">'+comps.map(c=>'<div class="record"><b>'+esc(c.label||c.key)+'</b><div><b>'+esc(c.available===false?'未评估':nfmt(c.value,1))+'</b><small>'+esc((present(c.effective_weight)?'有效权重 '+percent(c.effective_weight)+' · ':'')+String(c.explanation||'').slice(0,240))+'</small></div><span class="record-val">'+(c.available===false?'—':esc(nfmt(first(c.contribution,c.weighted),2)))+'</span></div>').join('')+'</div>':'')+'</section>'+
    '<section class="detail-group"><h3>近期异常 <span class="count">'+failures.length+'</span></h3>'+categoryHtml+records(failures,'failure')+(failures.length>12?'<details><summary>查看其余 '+(failures.length-12)+' 条记录</summary>'+records(failures,'failure',true)+'</details>':'')+'</section>'+
    '<section class="detail-group"><h3>分时可达性</h3>'+hourlyChart(n.hourly)+'</section>'+
    '<details class="detail-group diagnostic-group"><summary>各站点延迟、时间线与请求详情</summary>'+Object.keys(SITES).filter(s=>chosen.includes(s)).map(s=>siteDetail(n,data,s)).join('')+'<p class="helper">缺测不是访问失败；延迟只统计满足响应条件的请求。P95/P99 样本不足仅参考。</p></details>'+
    '<details class="detail-group diagnostic-group"><summary>下载测速 · '+whole(n.download_samples)+' 次成功</summary><p class="helper">测速中位 '+speed(downMetric(n))+' · 有效 '+whole(n.download_samples)+'/'+whole(n.download_attempts)+' 次 · 波动 '+percent(n.download_volatility_pct)+'。少于 3 次有效样本仅参考，未执行不记零。</p>'+records(downloads,'download')+(downloads.length>12?'<details><summary>查看其余 '+(downloads.length-12)+' 条记录</summary>'+records(downloads,'download',true)+'</details>':'')+'</details>'+
    networkDiagnostics(data,n)+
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
    $('export-button').addEventListener('click',()=>{if(state.job){const kind=$('export-kind').value;if(['rank','samples','endpoint','slots','local_baseline','node_dns'].includes(kind))window.location.href='/api/jobs/'+encodeURIComponent(state.job.id)+'/export.csv?kind='+kind;}});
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
