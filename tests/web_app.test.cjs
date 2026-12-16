/* Execute the real browser controller in a minimal DOM. No network, demo writes or model data. */
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const {test} = require('node:test');
const path = require('node:path');
const script = fs.readFileSync(path.join(__dirname, '../src/dotapulse/web/app.js'), 'utf8');

function controller({hash='#matches', storedMode='SYNTHETIC_DEMO', fetcher, manualTimers=false,dateClass=Date}={}) {
  const nodes = new Map(), events = new Map(), calls = [], historyCalls = [], timers=new Map();let timerId=0;
  const schedule=(fn,delay)=>{if(!manualTimers){const timer=setTimeout(fn,delay);timer.unref();return timer;}const id=++timerId;timers.set(id,{fn,delay});return id;};
  const cancel=id=>manualTimers?timers.delete(id):clearTimeout(id);
  const runTimer=delay=>{const entry=[...timers].find(([,t])=>t.delay===delay);if(!entry)return false;timers.delete(entry[0]);entry[1].fn();return true;};
  function element(selector) {
    if (!nodes.has(selector)) nodes.set(selector, {innerHTML:'',textContent:'',hidden:false,value:'',dataset:{},classList:{toggle(){}},setAttribute(){},addEventListener(type, fn){events.set(selector+':'+type, fn);},querySelectorAll(){return [];},querySelector(){return null;},contains(){return false;},focus(){context.document.activeElement=this;}});
    return nodes.get(selector);
  }
  const location = {hash};
  const context = {
    console, URLSearchParams, Date:dateClass, Intl, Number, Math, Set, Map, AbortController,
    setTimeout:schedule, clearTimeout:cancel, setInterval(){},
    location,
    history:{replaceState(a,b,url){historyCalls.push('replace');location.hash=url;},pushState(a,b,url){historyCalls.push('push');location.hash=url;}},
    localStorage:{getItem(key){return key==='dp-mode'?storedMode:null;},setItem(){},removeItem(){}},
    document:{activeElement:null,querySelector:element,querySelectorAll(){return [];},addEventListener(type,fn){events.set('document:'+type,fn);},hidden:false},
    window:{addEventListener(){},scrollTo(){},matchMedia(){return {matches:false};}},
    fetch:async (url,options={})=>{calls.push({url,options});return {ok:true,json:async()=>fetcher?fetcher(url, options):{items:[],next_cursor:null}};},
  };
  const start = script.indexOf("history.replaceState({dotapulse:true},'',location.hash||");
  assert.ok(start>0, 'test stops only the startup/polling statements');
  vm.runInNewContext(script.slice(0,start)+`globalThis.app={state,predictionChart,readRoute,directoryRows,availability,jobEstimate,selectJob,requestJob,jobCache,completed,modelBlock,archiveSummaryMap,fetchArchiveSummary,retrospectivePanel,fetchRetrospective,renderList,renderDetail,renderHistory,selectCatalog,fetchDetail,refresh,applyRoute,navigationChanged,writeRoute};})();`,context);
  return {...context.app, document:context.document, nodes, calls, events, location, historyCalls, timers, runTimer};
}
function snapshot(overrides={}) {
  return {source_mode:'LIVE_POLL',identity:'LIVE_POLL:2:1',source_match_id:'1',present:true,
    source_updated_at:new Date(Date.now()-30000).toISOString(),data:{game_mode:22,lobby_type:7,radiant_score:5,dire_score:3,players:[]}, ...overrides};
}
function forecast(overrides={}) {
  return snapshot({analysis_session_id:'state-session',model_kind:'live_score_logistic_v1',model_release_id:'model',semantic_hash:'fresh',forecast_availability:{scope:'live_state',status:'current',available_current_forecast:true,can_forecast:true},current_decision:{model_kind:'live_score_logistic_v1',model_release_id:'model',source_semantic_hash:'fresh',prediction_status:'AVAILABLE',probability_radiant:0.6},...overrides});
}

test('clean route opens available real matches despite stored demo; explicit deep routes remain supported',()=>{
  const app=controller();
  assert.equal(app.state.mode,'LIVE_POLL');
  assert.equal(app.readRoute().mode,'LIVE_POLL');
  assert.equal(app.readRoute().filter,'available');
  app.location.hash='#matches?mode=SYNTHETIC_DEMO&filter=forecast';
  assert.equal(app.readRoute().mode,'SYNTHETIC_DEMO');
  assert.equal(app.readRoute().filter,'forecast');
  app.location.hash='#matches?filter=all&catalog=old-lobby';
  assert.equal(app.readRoute().catalog,'old-lobby');
  assert.equal(app.readRoute().filter,'all');
});

test('starter link opens the recorded synthetic score history without creating a job',async()=>{
 const sid='11111111-2222-4333-8444-555555555555';
 const stamp=new Date().toISOString();
 const decisions=[0.35,0.65].map((p,i)=>({
  ...forecast().current_decision,analysis_session_id:sid,source_mode:'SYNTHETIC_DEMO',session_seq:i+1,
  probability_radiant:p,game_time_s:60*(i+1),observed_state:{radiant_score:i*2,dire_score:1},
  source_updated_at:stamp,inferred_at:stamp
 }));
 const demo=forecast({analysis_session_id:sid,source_mode:'SYNTHETIC_DEMO',status:'COMPLETED',current_decision:decisions[1]});
 const app=controller({fetcher:url=>{
  if(url.endsWith('/system'))return {starter_demo:{analysis_session_id:sid,source_mode:'SYNTHETIC_DEMO'}};
  if(url.endsWith(sid))return demo;
  if(url.includes('/predictions?'))return {items:decisions};
  return {items:[],next_cursor:null};
 }});
 await app.refresh();
 const landing=app.nodes.get('#session-list').innerHTML;
 assert.match(landing,/Синтетический матч/);
 assert.doesNotMatch(landing,/35,0%|65,0%|data-session=/);
 app.location.hash=landing.match(/class="starter-demo-card" href="([^"]+)"/)[1].replaceAll('&amp;','&');
 app.navigationChanged();await new Promise(resolve=>setImmediate(resolve));
 assert.equal(app.state.mode,'SYNTHETIC_DEMO');
 assert.equal(app.state.selected,sid);
 const detail=app.nodes.get('#match-detail').innerHTML;
 assert.match(detail,/Снимок сценария на 2:00/);
 assert.match(detail,/data-chart-provenance>Синтетическое демо/);
 assert.match(detail,/data-chart-slider/);
 assert.ok(app.calls.every(c=>(c.options.method||'GET')==='GET'));
});

test('default catalog retains stale, absent and completed All Pick; current forecasts stay separate',()=>{
  const app=controller(), stale=snapshot({present:false,known_completed:true,source_updated_at:'2026-01-01T00:00:00Z'});
  app.state.connected=true;
  app.state.filter='allpick';app.state.allPickCatalog={items:[stale]};
  app.state.catalog={items:[snapshot({data:{game_mode:19,lobby_type:12}})]};
  app.state.forecastCatalog={items:[]};
  assert.equal(app.directoryRows().length,1);
  assert.equal(app.completed(app.directoryRows()[0]),true);
  assert.equal(app.availability(stale).available,false);
  app.state.filter='forecast';assert.equal(app.directoryRows().length,0);
  app.state.filter='all';assert.equal(app.directoryRows()[0].data.game_mode,19);
  app.state.filter='allpick';app.state.search='no-match';assert.equal(app.directoryRows().length,0);
});

test('current probability requires connected matching state, never stale, closed, future or wrong model',()=>{
  const app=controller();app.state.connected=true;
  const fresh=forecast();assert.equal(app.availability(fresh).available,true);
  for(const changed of [
    {known_completed:true},
    {analysis_current:false},
    {source_updated_at:'2026-01-01T00:00:00Z'},
    {source_updated_at:new Date(Date.now()+60000).toISOString()},
    {semantic_hash:'newer-state'},
    {current_decision:{...fresh.current_decision,model_kind:'cohort_prior_no_meta_v1'}},
  ]) assert.equal(app.availability({...fresh,...changed}).available,false);
  app.state.connected=false;assert.equal(app.availability(fresh).available,false);
});

test('catalog-only click clears unrelated history and renders actual absent roster without fake heroes',async()=>{
  const app=controller();const row=snapshot({present:false,known_completed:true});
  app.state.allPickCatalog={items:[row]};app.state.history=[{probability_radiant:0.9}];
  await app.selectCatalog(row.identity,false);
  assert.equal(app.state.session._catalogOnly,true);
  assert.equal(app.state.history.length,0);
  assert.match(app.nodes.get('#match-detail').innerHTML,/Записанной истории нет/);
  assert.doesNotMatch(app.nodes.get('#match-detail').innerHTML,/class="hero"/);
  assert.match(app.nodes.get('#history-detail').innerHTML,/Записанной истории вероятности нет/);
});

test('saved baseline is never displayed as a match estimate',()=>{
  const app=controller();app.state.connected=true;
  app.state.session=snapshot({model_kind:'cohort_prior_no_meta_v1',forecast_closed_at:'2026-01-01T00:00:00Z',current_decision:{model_kind:'cohort_prior_no_meta_v1',prediction_status:'AVAILABLE',probability_radiant:0.55,game_time_s:120}});
  const html=app.modelBlock();
  assert.doesNotMatch(html,/historical-estimate|55,0%|Базовая частота/);
  assert.doesNotMatch(html,/probability-number/);
});

test('poll requests unfiltered All Pick and separate strict forecasts; no automatic demo POST',async()=>{
  const old=snapshot({present:false,source_updated_at:'2026-01-01T00:00:00Z'});
  const app=controller({fetcher:url=>url.includes('/system')?{active_model:{},heartbeats:[]}:url.includes('cohort=all_pick&scope=all')?{items:[old],next_cursor:null}:{items:[],next_cursor:null}});
  app.state.filter='allpick';await app.refresh();
  assert.equal(app.state.connected,true);
  assert.equal(app.directoryRows().length,1);
  assert.ok(app.calls.some(c=>c.url.includes('cohort=all_pick&scope=all&limit=200')));
  assert.ok(app.calls.some(c=>c.url.includes('cohort=all_pick&scope=live_state')));
  assert.ok(app.calls.every(c=>(c.options.method||'GET')==='GET'));
  assert.match(app.nodes.get('#session-list').innerHTML,/#1/);
});

test('route navigation restores catalog-only detail and then returns to searchable list',async()=>{
  const row=snapshot({present:false,known_completed:true});
  const key=encodeURIComponent(row.identity);
  const detailHash=`#matches?mode=LIVE_POLL&filter=allpick&catalog=${key}`;
  const app=controller({hash:detailHash,fetcher:url=>url.includes('/system')?{active_model:{},heartbeats:[]}:url.includes('cohort=all_pick&scope=all')?{items:[row],next_cursor:null}:{items:[],next_cursor:null}});
  const settle=()=>new Promise(resolve=>setImmediate(resolve));
  app.applyRoute();await settle();
  assert.equal(app.state.detailOpen,true);
  assert.equal(app.state.session.source_match_id,'1');
  app.location.hash='#matches?mode=LIVE_POLL&filter=all&q=event';
  app.navigationChanged();await settle();
  assert.equal(app.state.filter,'all');assert.equal(app.state.search,'event');assert.equal(app.state.detailOpen,false);
  app.location.hash=detailHash;app.navigationChanged();await settle();
  assert.equal(app.state.selectedCatalog,row.identity);
  assert.equal(app.state.session._catalogOnly,true);
});

test('unchanged catalog retains DOM and eager thumbnails; changed source content rerenders',()=>{
  const app=controller();app.state.connected=true;
  app.state.filter='allpick';
  const players=Array.from({length:10},(_,i)=>({hero_id:i+1,team:i<5?0:1}));
  app.state.heroes=Object.fromEntries(players.map(p=>[String(p.hero_id),{name:'Hero '+p.hero_id,portrait:`/assets/heroes/${p.hero_id}.png`}]));
  app.state.allPickCatalog={items:Array.from({length:9},(_,i)=>snapshot({identity:'row-'+i,source_match_id:String(i+1),data:{game_mode:22,lobby_type:7,radiant_score:5,dire_score:3,players}}))};
  app.renderList();
  const list=app.nodes.get('#session-list');
  assert.equal((list.innerHTML.match(/loading="eager"/g)||[]).length,80);
  assert.equal((list.innerHTML.match(/loading="lazy"/g)||[]).length,10);
  assert.match(list.innerHTML,/Снимок \d+ с назад/);
  let assignments=0,html=list.innerHTML;
  Object.defineProperty(list,'innerHTML',{get(){return html;},set(value){assignments++;html=value;}});
  app.renderList();app.renderList();
  assert.equal(assignments,0, 'unchanged poll must retain the existing images and listeners');
  app.state.allPickCatalog.items[0].data={...app.state.allPickCatalog.items[0].data,radiant_score:6};
  app.renderList();assert.equal(assignments,1,'changed score must update the visible row');
});

test('legacy baseline and draft history cannot leak percentages or graphs into product history',()=>{
 const app=controller();app.state.filter='archive';
 for(const kind of ['cohort_prior_no_meta_v1','draft_residual_v2']){
  const d={model_kind:kind,prediction_status:'AVAILABLE',probability_radiant:0.55,game_time_s:120};
  app.state.session=snapshot({analysis_session_id:'old',status:'COMPLETED_CONFIRMED',current_decision:d});app.state.sessions=[app.state.session];app.state.history=[d];
  assert.equal(app.directoryRows().length,0);
  app.renderDetail();app.renderHistory();
  for(const key of ['#match-detail','#history-detail'])assert.doesNotMatch(app.nodes.get(key).innerHTML,/55,0%|Базовая частота|Оценка драфта|<polyline/);
 }
});

function retrospectiveResult(id='closed',release='new-model') {
  const item={session_seq:1,game_time_s:120,source_updated_at:'2026-01-02T03:04:05Z',prediction_status:'AVAILABLE',probability_radiant:0.6,observed_state:{radiant_score:5,dire_score:3}};
  return {analysis_session_id:id,forecast_origin:'POST_HOC_ARCHIVED_INPUT',computed_at:'2026-01-03T03:04:05Z',current_forecast:false,quality_claim_permitted:false,status:'AVAILABLE',retrospective_model:{release_id:release,model_kind:'live_score_logistic_v1',validation_status:'EXPERIMENTAL'},available_count:2,unavailable_count:1,total_observations:3,items:[item,{...item,session_seq:2,game_time_s:180,prediction_status:'UNAVAILABLE',probability_radiant:null,reason:'unsupported_clock_phase'},{...item,session_seq:3,game_time_s:240}],latest_available:{...item,session_seq:3,game_time_s:240}};
}

test('post-hoc estimates stay separate, preserve unavailable gaps and cache only selected session/model',async()=>{
  const app=controller({fetcher:()=>retrospectiveResult()});
  app.state.system={active_model:{release_id:'new-model'}};app.state.selected='closed';
  app.state.session=snapshot({analysis_session_id:'closed',status:'COMPLETED_CONFIRMED'});
  await app.fetchRetrospective(app.state.session);await app.fetchRetrospective(app.state.session);
  assert.equal(app.calls.length,1);
  assert.ok(app.calls[0].url.endsWith('/closed/retrospective'));
  assert.equal(app.state.history.length,0);assert.equal(app.state.session.current_decision,undefined);
  const panel=app.retrospectivePanel();
  assert.match(panel,/Рассчитано сейчас; не прогноз, записанный во время игры/);
  assert.match(panel,/Оценки по архивным снимкам, рассчитанные сейчас/);
  assert.equal((panel.match(/class="chart-gap"/g)||[]).length,1,'connect a missing observation with a dashed bridge');
  assert.doesNotMatch(panel,/<polyline/,'sparse points cannot form a solid observed segment');
  assert.equal((panel.match(/data-chart-index=/g)||[]).length,2);
  assert.doesNotMatch(panel,/probability-row|probability-number/);
  app.state.system.active_model.release_id='changed-model';
  assert.equal(app.retrospectivePanel(),'','old model response must not be shown for a new active release');
});

test('no retrospective fetch for demo/active, and a late response cannot overwrite another selection',async()=>{
  let finish;
  const app=controller({fetcher:()=>new Promise(resolve=>{finish=resolve;})});
  app.state.system={active_model:{release_id:'new-model'}};
  await app.fetchRetrospective(snapshot({analysis_session_id:'active'}));
  await app.fetchRetrospective(snapshot({analysis_session_id:'demo',source_mode:'SYNTHETIC_DEMO',status:'COMPLETED_CONFIRMED'}));
  assert.equal(app.calls.length,0);
  app.state.selected='closed';app.state.session=snapshot({analysis_session_id:'closed',status:'COMPLETED_CONFIRMED'});
  const pending=app.fetchRetrospective(app.state.session);
  await new Promise(resolve=>setImmediate(resolve));
  app.state.selected='other';app.state.detailEpoch++;app.state.retrospective=null;app.state.retrospectiveKey=null;
  finish(retrospectiveResult());await pending;
  assert.equal(app.state.retrospective,null);
});

test('unchanged detail retains DOM; retrospective truncation states omitted count explicitly',()=>{
  const app=controller();app.state.session=snapshot({analysis_session_id:'closed',status:'COMPLETED_CONFIRMED'});
  app.renderDetail();const detail=app.nodes.get('#match-detail');let writes=0,html=detail.innerHTML;
  Object.defineProperty(detail,'innerHTML',{get(){return html;},set(value){writes++;html=value;}});
  app.renderDetail();app.renderDetail();assert.equal(writes,0);
  app.state.system={active_model:{release_id:'new-model'}};
  app.state.retrospective={status:'ready',data:{...retrospectiveResult(),truncated:true,omitted_earlier_observations:5,total_observations:8}};
  const panel=app.retrospectivePanel();
  assert.match(panel,/Более ранних наблюдений не показано: 5/);
});

function summaryResult(){return {forecast_origin:'POST_HOC_ARCHIVED_INPUT',current_forecast:false,quality_claim_permitted:false,scope:'latest_200_completed_real_sessions',computed_at:'2026-01-03T03:04:05Z',status:'AVAILABLE',model_release_id:'model',total_sessions:2,eligible_sessions:1,items:[{analysis_session_id:'eligible',available_count:3},{analysis_session_id:'blocked',available_count:0}]};}

test('one model-coherent summary makes archive estimates discoverable without per-session requests',async()=>{
  const app=controller({fetcher:()=>summaryResult()});
  app.state.system={active_model:{release_id:'model'}};app.state.filter='archive';app.state.selected='blocked';
  const completed=id=>snapshot({analysis_session_id:id,status:'COMPLETED_CONFIRMED',current_decision:{model_kind:'cohort_prior_no_meta_v1',prediction_status:'AVAILABLE',probability_radiant:0.55}});
  app.state.sessions=[completed('blocked'),completed('eligible')];
  await app.fetchArchiveSummary();await app.fetchArchiveSummary();
  assert.equal(app.calls.length,1);assert.equal(app.calls[0].url,'/api/v1/retrospective/catalog');
  assert.deepEqual(Array.from(app.directoryRows(),r=>r.analysis_session_id),['eligible']);
  assert.equal(app.state.selected,'blocked','summary cannot change the user selection');
  assert.equal(app.nodes.get('#archive-assessment').textContent,'С архивной оценкой (1)');
  app.state.assessment='available';assert.equal(app.directoryRows().length,1);
  app.writeRoute(false);assert.match(app.location.hash,/assessment=available/);
  assert.equal(app.readRoute().assessment,'available');
  app.state.archiveSummary.data.status='UNAVAILABLE';app.state.archiveSummary.data.items=[];
  assert.equal(app.directoryRows().length,0,'unknown summary never admits an unconfirmed archival estimate');
});

test('late summary from another navigation cannot change the directory or selection',async()=>{
  let finish;const app=controller({fetcher:()=>new Promise(resolve=>{finish=resolve;})});
  app.state.system={active_model:{release_id:'model'}};app.state.selected='unchanged';
  const pending=app.fetchArchiveSummary();await new Promise(resolve=>setImmediate(resolve));
  app.state.epoch++;app.state.archiveSummary=null;app.state.archiveSummaryKey=null;
  finish(summaryResult());await pending;
  assert.equal(app.state.archiveSummary,null);assert.equal(app.state.selected,'unchanged');
});

test('practice22/1 requires authoritative API current policy and shows out-of-training warning',()=>{
  const app=controller();app.state.connected=true;
  const s=forecast();s.data={...s.data,game_mode:22,lobby_type:1};
  s.current_decision={...s.current_decision,out_of_training_cohort:true,training_cohort:{game_mode:22,lobby_type:7},supported_serving_domain:{game_mode:22,lobby_types:[1,7],patch_id:'61',max_team_score:200}};
  assert.equal(app.availability(s).available,true);
  app.state.session=s;
  assert.match(app.modelBlock(),/Вне обучающего режима: экспериментальная оценка/);
  app.renderDetail();assert.match(app.nodes.get('#detail-source').textContent,/Тренировочное лобби · All Draft/);
  assert.equal(app.availability({...s,forecast_availability:undefined}).available,false,'domain metadata alone is never permission');
  assert.equal(app.availability({...s,current_decision:{...s.current_decision,out_of_training_cohort:undefined}}).available,false,'old bundle cannot display a transferred estimate');
  assert.equal(app.availability({...s,forecast_availability:{...s.forecast_availability,status:'not_supported',can_forecast:false}}).available,false);
  assert.equal(app.availability({...s,analysis_current:false}).available,false);
  for(const [game_mode,lobby_type] of [[19,12],[2,1],[1,0],[22,0]])assert.equal(app.availability({...s,data:{...s.data,game_mode,lobby_type}}).available,false);
});


test('main list groups available and pending live sessions before archive and excludes stale snapshots',()=>{
 const app=controller();app.state.connected=true;app.state.system={active_model:{release_id:'model'}};
 app.state.archiveSummary={status:'ready',data:summaryResult()};
 app.state.forecastCatalog={items:[forecast({identity:'live',source_match_id:'live'}),forecast({identity:'pending',source_match_id:'pending',forecast_availability:{scope:'live_state',status:'pending',can_forecast:true}}),forecast({identity:'stale',source_match_id:'stale',source_updated_at:'2026-01-01T00:00:00Z'})]};
 app.state.sessions=[snapshot({source_match_id:'archive',analysis_session_id:'eligible',status:'COMPLETED_CONFIRMED'}),snapshot({source_match_id:'blocked',analysis_session_id:'blocked',status:'COMPLETED_CONFIRMED'})];
 assert.deepEqual(Array.from(app.directoryRows(),r=>r.source_match_id),['live','pending','archive']);
 app.state.connected=false;assert.deepEqual(Array.from(app.directoryRows(),r=>r.source_match_id),['archive']);
 app.state.system.active_model.release_id='new';assert.equal(app.directoryRows().length,0);
});

test('archive primary score and clock use the same estimated input, not a later session snapshot',()=>{
 const app=controller();app.state.system={active_model:{release_id:'new-model'}};
 app.state.session=snapshot({analysis_session_id:'closed',status:'COMPLETED_CONFIRMED',game_time_s:3000,data:{game_mode:22,lobby_type:7,radiant_score:99,dire_score:88,players:[]}});
 app.state.retrospective={status:'ready',data:retrospectiveResult()};
 app.renderDetail();const html=app.nodes.get('#match-detail').innerHTML;
 assert.match(html,/60,0%/);assert.match(html,/40,0%/);assert.match(html,/<span>5<\/span><em>:<\/em><span>3<\/span>/);assert.match(html,/4:00/);
 assert.doesNotMatch(html,/50:00|<span>99<\/span>|<span>88<\/span>|Базовая частота/);
 assert.equal((html.match(/<svg/g)||[]).length,1);
 assert.ok(html.indexOf('60,0%')<html.indexOf('class="scoreboard"'));
});


test('closed real state forecast survives protected retrospective and takes priority without refetch',async()=>{
 const app=controller();app.state.system={active_model:{release_id:'new-model'}};
 const d={model_kind:'live_score_logistic_v1',model_release_id:'old-model',prediction_status:'AVAILABLE',probability_radiant:0.73,game_time_s:120,observed_state:{radiant_score:5,dire_score:3},source_updated_at:'2026-12-10T12:00:00Z',inferred_at:'2026-12-10T12:00:01Z'};
 const s=snapshot({analysis_session_id:'closed',status:'COMPLETED_CONFIRMED',model_release_id:'old-model',last_available_prediction:d,data:{game_mode:22,lobby_type:7,radiant_score:99,dire_score:88,players:[]}});
 app.state.sessions=[s];app.state.session=s;app.state.history=[d];
 app.state.retrospective={status:'ready',data:{...retrospectiveResult(),status:'UNAVAILABLE',reason:'protected_window',latest_available:null,items:[]}};
 assert.equal(app.directoryRows().length,1);
 app.renderDetail();const html=app.nodes.get('#match-detail').innerHTML;
 assert.match(html,/73,0%/);assert.match(html,/27,0%/);assert.match(html,/Прогноз на 2:00, записан во время игры/);
 assert.match(html,/<span>5<\/span><em>:<\/em><span>3<\/span>/);assert.doesNotMatch(html,/Расчёт по снимкам завершённого/);
 await app.fetchRetrospective(s);assert.equal(app.calls.length,0);
 app.state.sessions=[{...s,model_release_id:'wrong'}];assert.equal(app.directoryRows().length,0);
});


test('connection alert is concise and not duplicated inside the selected match',async()=>{
 const app=controller({fetcher:()=>{throw new Error('offline');}});
 app.state.session=snapshot({analysis_session_id:'closed',status:'COMPLETED_CONFIRMED',outcome_status:'CONFIRMED',radiant_win:false});
 await app.refresh();
 assert.equal(app.nodes.get('#api-alert').textContent,'Нет связи с сервером. Показаны последние загруженные данные.');
 const html=app.nodes.get('#match-detail').innerHTML;
 assert.doesNotMatch(html,/Нет связи с сервером|Автоматического перехода|Локальный API/);
 assert.match(html,/Итог матча: победа Dire/);
});


const jobId='aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee';
function candidate(overrides={}){return snapshot({candidate_id:jobId,job_id:jobId,purpose:'ARCHIVED_SNAPSHOT_ESTIMATE',model_release_id:'pinned-model',processing_state:null,source_match_id:'9131159443',semantic_hash:'archived',game_time_s:336,source_updated_at:'2026-12-09T22:30:00Z',data:{game_mode:22,lobby_type:7,radiant_score:8,dire_score:5,players:[]},...overrides});}
function job(status='SUCCEEDED',overrides={}){const c=candidate();return {_verified:true,job_id:jobId,candidate_id:jobId,purpose:c.purpose,status,processing_state:status,model_release_id:c.model_release_id,snapshot:c,result:status==='SUCCEEDED'?{prediction_status:'AVAILABLE',model_kind:'live_score_logistic_v1',model_release_id:c.model_release_id,probability_radiant:0.65,game_time_s:336,observed_state:{radiant_score:8,dire_score:5},source_updated_at:c.source_updated_at,inferred_at:'2026-12-10T18:00:00Z',source_semantic_hash:'archived',forecast_origin:'ARCHIVED_SNAPSHOT_ESTIMATE',current_forecast:false,quality_claim_permitted:false}:null,...overrides};}

test('explicit candidate click creates one deterministic job; double click shares POST and reload GET restores',async()=>{
 let finish;const app=controller({fetcher:()=>new Promise(resolve=>{finish=resolve;})});app.state.candidates=[candidate()];
 const first=app.selectJob(jobId,true,candidate()),second=app.selectJob(jobId,true,candidate());
 assert.equal(app.calls.length,1);assert.equal(app.calls[0].options.method,'POST');assert.equal(app.calls[0].options.headers['Idempotency-Key'],jobId);
 assert.match(app.location.hash,new RegExp('job='+jobId));
 await new Promise(resolve=>setImmediate(resolve));finish(job());await Promise.all([first,second]);
 assert.match(app.nodes.get('#match-detail').innerHTML,/65,0%/);assert.match(app.nodes.get('#match-detail').innerHTML,/Архивный снимок/);assert.doesNotMatch(app.nodes.get('#match-detail').innerHTML,/Завершён/);
 const restored=controller({hash:app.location.hash,fetcher:()=>job()});
 await restored.selectJob(restored.readRoute().job,false);
 assert.equal(restored.calls.length,1);assert.equal(restored.calls[0].options.method,undefined);assert.equal(restored.state.job.job_id,jobId);
});

test('lost POST response recovers by GET same ID without creating a second task',async()=>{
 const app=controller({fetcher:(url,options)=>{if(options.method==='POST')throw new Error('lost response');return job();}});
 await app.selectJob(jobId,true,candidate());
 assert.equal(app.calls.length,2);assert.equal(app.calls.filter(c=>c.options.method==='POST').length,1);assert.ok(app.calls[1].url.endsWith('/jobs/'+jobId));assert.equal(app.state.job.status,'SUCCEEDED');
});

test('job response after navigation cannot change the selected card; archived pinned result survives active model switch',async()=>{
 let finish;const app=controller({fetcher:()=>new Promise(resolve=>{finish=resolve;})});const pending=app.selectJob(jobId,true,candidate());
 app.state.detailEpoch++;app.state.selectedJob=null;app.state.job=null;app.state.session=snapshot({source_match_id:'other'});
 await new Promise(resolve=>setImmediate(resolve));finish(job());await pending;assert.equal(app.state.job,null);assert.equal(app.state.session.source_match_id,'other');
 app.state.system={active_model:{release_id:'different-model'}};assert.equal(app.jobEstimate(job()).probability_radiant,0.65);
});

test('CURRENT job requires server current gate and local freshness, semantic and pin validation',()=>{
 const app=controller();app.state.connected=true;
 const c=forecast({candidate_id:jobId,source_match_id:'live'}),d={...c.current_decision,game_time_s:100,observed_state:{radiant_score:5,dire_score:3},source_updated_at:c.source_updated_at};
 const live=job('SUCCEEDED',{purpose:'CURRENT',model_release_id:'model',snapshot:c,result:d,forecast_availability:c.forecast_availability});
 assert.equal(app.jobEstimate(live).probability_radiant,0.6);
 for(const changed of [{forecast_availability:{scope:'live_state',status:'stale'}},{snapshot:{...c,semantic_hash:'changed'}},{snapshot:{...c,analysis_current:false}},{snapshot:{...c,source_updated_at:'2026-01-01T00:00:00Z'}},{result:{...d,model_release_id:'other'}}])assert.equal(app.jobEstimate({...live,...changed}),null);
 app.state.connected=false;assert.equal(app.jobEstimate(live).probability_radiant,0.6,'verified job availability is independent of unrelated core connection');assert.equal(app.jobEstimate({...live,_verified:false}),null);
});

test('root candidate loading is read-only and progress/failure never shows a placeholder probability',async()=>{
 const app=controller({fetcher:url=>url.includes('/system')?{active_model:{},heartbeats:[]}:url.includes('/on-demand/candidates')?{items:[candidate()]}:{items:[],next_cursor:null}});
 await app.refresh();assert.equal(app.directoryRows().length,1);assert.ok(app.calls.every(c=>c.options.method!=='POST'));assert.match(app.nodes.get('#session-list').innerHTML,/Рассчитать/);
 app.state.selectedJob=jobId;app.state.session=candidate();app.state.job=job('RUNNING');app.renderDetail();assert.match(app.nodes.get('#match-detail').innerHTML,/Рассчитываем вероятность/);assert.doesNotMatch(app.nodes.get('#match-detail').innerHTML,/65,0%/);
 app.state.job=job('UNAVAILABLE',{reason:'protected_window'});app.renderDetail();assert.match(app.nodes.get('#match-detail').innerHTML,/Расчёт недоступен/);assert.doesNotMatch(app.nodes.get('#match-detail').innerHTML,/65,0%/);
});


test('CURRENT job polling failure clears cached current p while archived result remains historical',async()=>{
 const app=controller({fetcher:()=>{throw new Error('unreachable');}});app.state.connected=true;
 const c=forecast(),d={...c.current_decision,game_time_s:100,observed_state:{radiant_score:5,dire_score:3},source_updated_at:c.source_updated_at};
 const live=job('SUCCEEDED',{purpose:'CURRENT',model_release_id:'model',snapshot:c,result:d,forecast_availability:c.forecast_availability});
 app.jobCache.set(jobId,live);app.state.selectedJob=jobId;app.state.job=live;app.state.session=c;
 assert.equal(app.jobEstimate(live).probability_radiant,0.6);await app.requestJob(jobId);
 assert.equal(app.jobEstimate(app.state.job),null);assert.equal(app.jobEstimate(app.jobCache.get(jobId)),null);assert.doesNotMatch(app.nodes.get('#match-detail').innerHTML,/60,0%/);
});


test('CURRENT success hands off with replaceState to the live session and next observation updates p',async()=>{
 const sid='11111111-2222-4333-8444-555555555555';let sequence=1;
 const session=()=>{const s=forecast({analysis_session_id:sid,semantic_hash:'state-'+sequence,game_time_s:100+sequence});s.data={...s.data,radiant_score:5+sequence};s.current_decision={...s.current_decision,analysis_session_id:sid,session_seq:sequence,source_semantic_hash:s.semantic_hash,probability_radiant:sequence===1?0.6:0.7,game_time_s:s.game_time_s,observed_state:{radiant_score:5+sequence,dire_score:3},source_updated_at:s.source_updated_at};return s;};
 const app=controller({fetcher:url=>url.includes('/on-demand/')?job('SUCCEEDED',{purpose:'CURRENT',model_release_id:'model',snapshot:session(),result:session().current_decision,forecast_availability:session().forecast_availability,analysis_session_id:sid}):url.endsWith('/predictions?limit=100&after_sequence=0')?{items:[session().current_decision],current_decision:session().current_decision}:session()});
 app.state.connected=true;
 await app.selectJob(jobId,true,candidate({purpose:'CURRENT'}));
 assert.equal(app.state.selectedJob,null);assert.equal(app.state.selected,sid);assert.equal(app.state.session.current_decision.probability_radiant,0.6);
 assert.match(app.location.hash,new RegExp('session='+sid));assert.doesNotMatch(app.location.hash,/job=/);assert.deepEqual(app.historyCalls,['push','replace']);
 sequence=2;await app.fetchDetail(true);
 assert.equal(app.state.session.current_decision.probability_radiant,0.7);assert.match(app.nodes.get('#match-detail').innerHTML,/70,0%/);
 assert.equal(app.calls.filter(c=>c.options.method==='POST').length,1);
});

test('archived job p requires exactly the pinned snapshot hash, scores, clock and source time',()=>{
 const app=controller(),j=job();assert.equal(app.jobEstimate(j).probability_radiant,0.65);
 for(const delta of [{source_semantic_hash:'different'},{game_time_s:337},{observed_state:{radiant_score:9,dire_score:5}},{source_updated_at:'2026-12-09T22:31:00Z'}])assert.equal(app.jobEstimate({...j,result:{...j.result,...delta}}),null);
});


test('ready archive wins over unprocessed archive candidate for the same match; CURRENT candidate stays ahead',()=>{
 const app=controller();app.state.connected=true;app.state.system={active_model:{release_id:'model'}};app.state.archiveSummary={status:'ready',data:summaryResult()};
 app.state.sessions=[snapshot({source_match_id:'9131159443',analysis_session_id:'eligible',status:'COMPLETED_CONFIRMED'})];app.state.candidates=[candidate()];
 let rows=app.directoryRows();assert.equal(rows.length,1);assert.equal(rows[0].analysis_session_id,'eligible');assert.equal(rows[0]._candidate,undefined);
 app.state.candidates=[candidate({purpose:'CURRENT',source_updated_at:new Date().toISOString()})];rows=app.directoryRows();assert.equal(rows.length,1);assert.equal(rows[0].candidate_id,jobId);
});

test('All Pick and All modes expose the trusted candidate action, but catalog restoration never POSTs',async()=>{
 const app=controller({fetcher:()=>job()});const row=snapshot({source_match_id:'9131159443'});app.state.candidates=[candidate()];app.state.catalog={items:[row]};app.state.allPickCatalog={items:[row]};
 for(const filter of ['allpick','all']){app.state.filter=filter;const item=app.directoryRows()[0];assert.equal(item._candidate,true);assert.equal(item.candidate_id,jobId);app.renderList();assert.match(app.nodes.get('#session-list').innerHTML,/data-candidate=/);}
 await app.selectCatalog(row.identity,false);assert.equal(app.calls.filter(c=>c.options.method==='POST').length,0);assert.equal(app.state.selectedJob,jobId);
 const explicit=controller({fetcher:()=>job()});explicit.state.candidates=[candidate()];explicit.state.allPickCatalog={items:[row]};await explicit.selectCatalog(row.identity,true);assert.equal(explicit.calls.filter(c=>c.options.method==='POST').length,1);
});


test('deferred optional catalogs and candidates do not block ready archive bootstrap; requests stay single-flight',async()=>{
 const pending=[];const archived=snapshot({analysis_session_id:'eligible',source_match_id:'ready',status:'COMPLETED_CONFIRMED'});
 const app=controller({fetcher:url=>url.includes('/live/catalog')||url.includes('/on-demand/candidates')?new Promise(resolve=>pending.push(resolve)):url.includes('/system')?{active_model:{release_id:'model'},heartbeats:[]}:url.includes('/retrospective/catalog')?summaryResult():{items:[archived],next_cursor:null}});
 await app.refresh();await new Promise(resolve=>setImmediate(resolve));
 assert.equal(app.state.connected,true);assert.equal(app.state.busy,false);assert.equal(app.directoryRows()[0].source_match_id,'ready');assert.match(app.nodes.get('#session-list').innerHTML,/#ready/);
 await app.refresh();assert.equal(app.calls.filter(c=>c.url.includes('/live/catalog')||c.url.includes('/on-demand/candidates')).length,4);assert.equal(app.calls.filter(c=>c.options.method==='POST').length,0);
 pending.forEach(resolve=>resolve({items:[]}));await new Promise(resolve=>setImmediate(resolve));
});

test('late optional responses after navigation cannot replace the new mode directory',async()=>{
 const pending=[];const app=controller({fetcher:url=>url.includes('/live/catalog')||url.includes('/on-demand/candidates')?new Promise(resolve=>pending.push(resolve)):url.includes('/system')?{active_model:{},heartbeats:[]}:{items:[],next_cursor:null}});
 await app.refresh();await new Promise(resolve=>setImmediate(resolve));app.state.epoch++;app.state.mode='SYNTHETIC_DEMO';app.state.catalog=null;app.state.candidates=[];
 pending.forEach(resolve=>resolve({items:[candidate()]}));await new Promise(resolve=>setImmediate(resolve));assert.equal(app.state.catalog,null);assert.equal(app.state.candidates.length,0);assert.equal(app.state.mode,'SYNTHETIC_DEMO');
});

test('catalog deep link waits for deferred pages and restores without POST or premature not-found',async()=>{
 const pending=[];const row=snapshot({source_match_id:'9131159443'});const app=controller({hash:'#matches?filter=allpick&catalog='+encodeURIComponent(row.identity),fetcher:url=>url.includes('/live/catalog')?new Promise(resolve=>pending.push(resolve)):url.includes('/on-demand/candidates')?{items:[candidate()]}:url.includes('/on-demand/jobs/')?job():url.includes('/system')?{active_model:{},heartbeats:[]}:{items:[],next_cursor:null}});
 app.applyRoute();await new Promise(resolve=>setImmediate(resolve));assert.equal(app.state.restorePending,true);assert.doesNotMatch(app.nodes.get('#match-detail')?.innerHTML||'',/Снимок не найден/);
 pending.forEach(resolve=>resolve({items:[row]}));await new Promise(resolve=>setImmediate(resolve));await new Promise(resolve=>setImmediate(resolve));assert.equal(app.state.selectedJob,jobId);assert.equal(app.calls.filter(c=>c.options.method==='POST').length,0);
});

test('optional catalog failure removes cached current rows without marking successful core offline',async()=>{
 const app=controller({fetcher:url=>url.includes('/live/catalog')?Promise.reject(new Error('timeout')):url.includes('/system')?{active_model:{},heartbeats:[]}:{items:[],next_cursor:null}});
 app.state.connected=true;app.state.forecastCatalog={items:[forecast()]};app.state.catalog={items:[forecast()]};app.state.allPickCatalog={items:[forecast()]};
 await app.refresh();await new Promise(resolve=>setImmediate(resolve));assert.equal(app.state.connected,true);assert.equal(app.state.forecastCatalog,null);assert.equal(app.directoryRows().length,0);
});


test('selected job polls independently while critical sessions never resolve, even with core offline',async()=>{
 let finishCore,jobReads=0;const app=controller({manualTimers:true,fetcher:url=>url.includes('/on-demand/jobs/')?job(++jobReads===1?'QUEUED':'SUCCEEDED'):url.includes('/analysis-sessions?')?new Promise(resolve=>{finishCore=resolve;}):url.includes('/system')?{active_model:{},heartbeats:[]}:{items:[],next_cursor:null}});
 await app.selectJob(jobId,false);assert.equal(app.state.job.status,'QUEUED');
 const core=app.refresh();await new Promise(resolve=>setImmediate(resolve));assert.equal(app.state.busy,true);app.state.connected=false;
 assert.equal(app.runTimer(1000),true);await new Promise(resolve=>setImmediate(resolve));
 assert.equal(app.state.busy,true);assert.equal(app.state.job.status,'SUCCEEDED');assert.match(app.nodes.get('#match-detail').innerHTML,/65,0%/);assert.match(app.nodes.get('#match-detail').innerHTML,/Архивный снимок/);assert.equal(jobReads,2);assert.equal(app.runTimer(1000),false,'terminal success stops polling');assert.equal(app.calls.filter(c=>c.options.method==='POST').length,0);
 finishCore({items:[],next_cursor:null});await core;
});

test('job polling errors back off and queued timer cannot fetch after selection epoch changes',async()=>{
 let attempts=0;const app=controller({manualTimers:true,fetcher:()=>{attempts++;throw new Error('offline');}});
 await app.selectJob(jobId,false);assert.equal(attempts,1);assert.equal(app.runTimer(1000),false);assert.equal(app.runTimer(2000),true);await new Promise(resolve=>setImmediate(resolve));assert.equal(attempts,2);
 assert.equal(app.runTimer(2000),false);app.state.detailEpoch++;app.state.selectedJob=null;
 assert.equal(app.runTimer(4000),true);await new Promise(resolve=>setImmediate(resolve));assert.equal(attempts,2,'stale selection never polls');assert.equal(app.calls.filter(c=>c.options.method==='POST').length,0);
});


test('verified CURRENT GET hands off independently while unrelated core sessions are stalled/offline',async()=>{
 let finishCore;const sid='11111111-2222-4333-8444-555555555555';const s=forecast({analysis_session_id:sid});s.current_decision={...s.current_decision,game_time_s:100,observed_state:{radiant_score:5,dire_score:3},source_updated_at:s.source_updated_at};
 const app=controller({manualTimers:true,fetcher:url=>url.includes('/analysis-sessions?')?new Promise(resolve=>{finishCore=resolve;}):url.includes('/on-demand/jobs/')?job('SUCCEEDED',{purpose:'CURRENT',model_release_id:'model',snapshot:s,result:s.current_decision,forecast_availability:s.forecast_availability,analysis_session_id:sid}):url.includes('/predictions?')?{items:[s.current_decision],current_decision:s.current_decision}:url.includes('/analysis-sessions/')?s:url.includes('/system')?{active_model:{},heartbeats:[]}:{items:[],next_cursor:null}});
 const core=app.refresh();await new Promise(resolve=>setImmediate(resolve));app.state.connected=false;
 await app.selectJob(jobId,false);assert.equal(app.state.busy,true);assert.equal(app.state.selectedJob,null);assert.equal(app.state.selected,sid);assert.match(app.location.hash,new RegExp('session='+sid));assert.match(app.nodes.get('#match-detail').innerHTML,/60,0%/);assert.equal(app.calls.filter(c=>c.options.method==='POST').length,0);
 finishCore({items:[],next_cursor:null});await core;
});

test('online directory keeps serving verified live sessions when diagnostics times out', async()=>{
 const current=forecast();
 const app=controller({fetcher:url=>{
  if(url.endsWith('/system'))throw new Error('504');
  if(url.includes('scope=live_state'))return {items:[current]};
  return {items:[]};
 }});
 app.state.filter='forecast';app.renderList();
 assert.match(app.nodes.get('#session-list').innerHTML,/Загружаем/);
 await app.refresh();await new Promise(resolve=>setImmediate(resolve));
 assert.equal(app.state.connected,true);
 assert.match(app.nodes.get('#session-list').innerHTML,/60,0%/);
 assert.match(app.nodes.get('#system-detail').textContent,/временно недоступно/);
});

test('online includes pending sessions without displaying a probability from the preceding snapshot',()=>{
 const app=controller();
 app.state.filter='forecast';app.state.connected=true;
 app.state.forecastCatalog={items:[forecast({forecast_availability:{scope:'live_state',status:'pending',can_forecast:true,available_current_forecast:false}})]};
 app.renderList();const list=app.nodes.get('#session-list').innerHTML;
 assert.match(list,/Расчёт/);assert.doesNotMatch(list,/60,0%/);
 app.state.forecastCatalog=null;app.state.optionalStatus={forecastCatalog:'error'};app.renderList();
 assert.match(app.nodes.get('#session-list').innerHTML,/Каталог онлайн временно недоступен/);
});

test('pasted exact ID finds an archived job from the live tab and preserves search on return',async()=>{
 const id='9131128944',job='57413ce4-cbd6-53b0-8854-be7eed0e18f3';
 const app=controller({manualTimers:true,fetcher:url=>{
  assert.equal(url, '/api/v1/matches/'+id+'/lookup');
  return {match_id:id,session_id:null,job_id:job,catalog_item:null,known_completed:false};
 }});
 app.state.filter='forecast';
 app.events.get('#search:input')({target:{value:' # 9131128944 '}});
 assert.ok(app.runTimer(220));
 await new Promise(resolve=>setImmediate(resolve));
 assert.match(app.nodes.get('#session-list').innerHTML,new RegExp('data-lookup-job="'+job+'"'));
 assert.match(app.location.hash,/q=/);
 assert.ok(app.calls.every(c=>(c.options.method||'GET')==='GET'));
});

test('missing match, lookup connection error and known completed without a snapshot differ', async()=>{
 for (const [result,wanted] of [[404,/не найден/],[503,/Поиск недоступен/],[200,/Снимки для прогноза отсутствуют/]]) {
  const app=controller({manualTimers:true,fetcher:()=>{
   if(result!==200)throw Object.assign(new Error(),{status:result});
   return {match_id:'9131128944',session_id:null,job_id:null,catalog_item:null,known_completed:true};
  }});
  app.events.get('#search:input')({target:{value:'9131128944'}});
  app.runTimer(220);await new Promise(resolve=>setImmediate(resolve));
  assert.match(app.nodes.get('#session-list').innerHTML,wanted);
  assert.doesNotMatch(app.nodes.get('#session-list').innerHTML,/data-candidate=/);
 }
});

test('reload restores exact-match catalog detail outside the paged lists without creating a job',async()=>{
 const id='9131128944',row=snapshot({identity:'LIVE_POLL:919:'+id,source_match_id:id,present:false});
 const app=controller({hash:'#matches?mode=LIVE_POLL&filter=forecast&q='+id+'&catalog='+encodeURIComponent(row.identity),fetcher:url=>{
  if(url.endsWith('/lookup')) return {match_id:id,session_id:null,job_id:null,catalog_item:row,known_completed:false};
  if(url.includes('/system')) return {active_model:{},heartbeats:[]};
  return {items:[],next_cursor:null};
 }});
 app.applyRoute();await new Promise(resolve=>setImmediate(resolve));
 assert.equal(app.state.selectedCatalog,row.identity);
 assert.equal(app.state.session.source_match_id,id);
 assert.ok(app.calls.every(c=>(c.options.method||'GET')==='GET'));
 app.state.search='';assert.equal(app.directoryRows().length,0);
});

test('cached current candidate expires in the main directory as well as online',()=>{
 const app=controller();app.state.connected=true;
 const now=Date.now();
 for(const filter of ['available','forecast']){
  app.state.filter=filter;
  for(const [delta,expected] of [[-179000,1],[-181000,0],[90000,0]]){
   app.state.candidates=[candidate({purpose:'CURRENT',source_updated_at:new Date(now+delta).toISOString()})];
   assert.equal(app.directoryRows().length,expected);
  }
 }
 app.state.filter='available';app.state.candidates=[candidate()];
 assert.equal(app.directoryRows().length,1,'archived estimates retain their original source time');
});

const importedFixture = id => ({
 match_id:id,source:'opendota',players:[],start_time:'2026-12-10T10:00:00Z',duration_s:2000,
 game_mode:22,lobby_type:7,radiant_score:42,dire_score:25,
 prediction:{status:'AVAILABLE',model_kind:'draft_residual_v2',forecast_origin:'POST_HOC_DRAFT_ESTIMATE',
  probability_radiant:0.62,current_forecast:false,quality_claim_permitted:false}
});
const nextTick=()=>new Promise(resolve=>setImmediate(resolve));

test('pasting a complete match ID imports a local miss once and renders a historical draft estimate',async()=>{
 const id='9000000001',app=controller({manualTimers:true,fetcher:async(url,options)=>{
  if(url.endsWith('/lookup'))throw Object.assign(new Error(),{status:404});
  assert.equal(url,'/api/v1/matches/'+id+'/import');assert.equal(options.headers['Idempotency-Key'],id);
  return importedFixture(id);
 }});
 app.events.get('#search:paste')({clipboardData:{getData:()=>'#'+id}});
 app.events.get('#search:input')({target:{value:'#'+id},inputType:'insertFromPaste'});
 app.events.get('#match-search:submit')({preventDefault(){}});
 app.runTimer(220);await nextTick();
 const html=app.nodes.get('#session-list').innerHTML;
 assert.match(html,/62,0%/);assert.match(html,/38,0%/);assert.match(html,/Рассчитана после матча/);
 assert.equal(app.calls.filter(c=>c.options.method==='POST').length,1);
});

test('typing ten digits waits for input to settle, cancels changed ID, and imported links restore via GET',async()=>{
 const id='9000000001',app=controller({manualTimers:true,fetcher:async url=>{
  if(url.includes('/lookup'))throw Object.assign(new Error(),{status:404});
  return importedFixture(id);
 }});
 const input=value=>app.events.get('#search:input')({target:{value},inputType:'insertText'});
 input(id);app.runTimer(220);await nextTick();assert.equal(app.calls.length,1);
 input(id.slice(0,8));assert.equal(app.runTimer(850),false);app.runTimer(220);await nextTick();
 assert.ok(app.calls.every(c=>c.options.method!=='POST'));
 input(id);app.runTimer(220);await nextTick();app.runTimer(850);await nextTick();
 assert.equal(app.calls.filter(c=>c.options.method==='POST').length,1);
 const restored=controller({manualTimers:true,hash:'#matches?mode=LIVE_POLL&q='+id,fetcher:async url=>{
  if(url.endsWith('/lookup'))return {match_id:id,imported_match:importedFixture(id)};
  return {items:[]};
 }});
 restored.applyRoute();await nextTick();assert.match(restored.nodes.get('#session-list').innerHTML,/62,0%/);
 assert.ok(restored.calls.every(c=>c.options.method!=='POST'));
});

test('OpenDota error statuses and unavailable imported forecasts stay distinct',async()=>{
 const id='9000000001';
 for(const [status,label] of [[404,/не опубликовала/],[429,/лимит/],[502,/не отвечает/],[503,/недоступен/],[0,/Не удалось получить/],[200,/Оценка недоступна/]]){
  const app=controller({manualTimers:true,fetcher:async url=>{
   if(url.endsWith('/lookup'))throw Object.assign(new Error(),{status:404});
   if(status!==200)throw Object.assign(new Error(),{status});
   const result=importedFixture(id);result.prediction.status='UNAVAILABLE';result.prediction.reason='invalid_roster';return result;
  }});
  app.events.get('#search:input')({target:{value:id}});app.runTimer(220);await nextTick();app.runTimer(850);await nextTick();
  assert.match(app.nodes.get('#session-list').innerHTML,label);
  assert.doesNotMatch(app.nodes.get('#session-list').innerHTML,/62,0%/);
 }
});

test('incomplete import remains visible while checking a concurrent manual refresh using GET only',async()=>{
 const id='9000000001';
 const partial=importedFixture(id);partial.prediction.status='UNAVAILABLE';partial.prediction.reason='invalid_roster';
 let getCount=0;
 const app=controller({manualTimers:true,hash:'#matches?q='+id,fetcher:async(url,options)=>{
  if(options.method==='POST')throw Object.assign(new Error(),{status:409});
  if(url.endsWith('/lookup')){
   getCount++;
   return {match_id:id,import_refresh_due:getCount<3,imported_match:getCount<3?partial:importedFixture(id)};
  }
  return {items:[]};
 }});
 app.applyRoute();await nextTick();
 const panel=()=>app.nodes.get('#session-list').innerHTML;
 assert.match(panel(),/data-refresh-import/);assert.doesNotMatch(panel(),/62,0%/);
 assert.equal(app.calls.filter(c=>c.options.method==='POST').length,0);
 app.events.get('#session-list:click')({target:{closest:s=>s==='[data-refresh-import]'}});
 await nextTick();assert.match(panel(),/Оценка недоступна/);assert.match(panel(),/уже загружается/);
 assert.ok(app.runTimer(1000));await nextTick();assert.doesNotMatch(panel(),/62,0%/);
 assert.ok(app.runTimer(2000));await nextTick();assert.match(panel(),/62,0%/);assert.doesNotMatch(panel(),/data-refresh-import/);
 assert.equal(app.calls.filter(c=>c.options.method==='POST').length,1);
});

test('single saved observation shows its true time, score and complementary odds without a fabricated axis',()=>{
 const app=controller(), point={...forecast().current_decision,game_time_s:218,observed_state:{radiant_score:5,dire_score:3}};
 const html=app.predictionChart([point]);
 assert.match(html,/Один снимок/);assert.match(html,/3:38/);assert.match(html,/5 : 3/);
 assert.match(html,/60,0%/);assert.match(html,/40,0%/);assert.doesNotMatch(html,/<svg|type="range"|4:38/);
 assert.doesNotMatch(app.predictionChart([{...point,probability_radiant:1.5}]),/150,0%|<svg/);
});

test('slider visits only measured points while dashed intervals connect sparse sections of the chart',()=>{
 const {predictionChart}=controller();
 const point={...forecast().current_decision,game_time_s:60,session_seq:1};
 const row=(seq,time,extra={})=>({...point,session_seq:seq,game_time_s:time,...extra});
 const html=predictionChart([point,row(2,120),row(3,250),row(4,260,{model_kind:'draft_residual_v2'}),row(5,270),row(6,250),row(8,280)]);
 assert.equal((html.match(/<polyline/g)||[]).length,1);assert.equal((html.match(/data-chart-index=/g)||[]).length,6);
 assert.match(html,/type="range" min="0" max="5" step="1" value="5"/);assert.match(html,/6 из 6, 4:40/);
 assert.equal((html.match(/class="chart-gap"/g)||[]).length,4);assert.match(html,/Пунктир соединяет/);
 const paused=predictionChart([point,row(2,60,{probability_radiant:0.4})]);
 assert.doesNotMatch(paused,/NaN|Infinity|2:00/);assert.match(paused,/data-chart-slider/);assert.match(paused,/40,0%/);
});

test('returning to the same history restores the plot after the route clears the panel',()=>{
 const app=controller();
 const point={...forecast().current_decision,game_time_s:218,session_seq:1};
 const match=forecast();app.state.session=match;app.state.history=[point];app.renderHistory();
 const detail=app.nodes.get('#history-detail'),initial=detail.innerHTML;
 assert.match(initial,/prediction-history/);
 app.state.session=null;app.renderHistory();assert.match(detail.innerHTML,/Матч не выбран/);
 detail.firstChild={}; // The empty state replaced the previously rendered subtree.
 app.state.session=match;app.renderHistory();assert.equal(detail.innerHTML,initial);
});

test('tracking capacity refusal does not poll a nonexistent job and can be retried explicitly',async()=>{
 let full=true;
 const app=controller({manualTimers:true,fetcher:()=>{
  if(full)throw Object.assign(new Error(),{status:429,code:'live_tracking_capacity'});
  return job();
 }});
 await app.selectJob(jobId,true,candidate());
 assert.match(app.nodes.get('#match-detail').innerHTML,/места для отслеживания/);
 assert.match(app.nodes.get('#history-detail').innerHTML,/места для отслеживания/);
 assert.equal(app.calls.length,1);assert.equal(app.timers.size,0);
 full=false;await app.requestJob(jobId,true);
 assert.match(app.nodes.get('#match-detail').innerHTML,/65,0%/);
});

test('completed synthetic sessions can be reopened in demo without appearing among real games',()=>{
 const app=controller();app.state.mode='SYNTHETIC_DEMO';
 const demo=snapshot({source_mode:'SYNTHETIC_DEMO',analysis_session_id:'sample',status:'COMPLETED'});
 app.state.sessions=[demo,snapshot()];app.state.session=demo;
 for(const filter of ['available','archive']){
  app.state.filter=filter;assert.deepEqual(Array.from(app.directoryRows(),x=>x.analysis_session_id),['sample']);
 }
 app.state.filter='forecast';assert.equal(app.directoryRows().length,0);
 app.renderDetail();assert.match(app.nodes.get('#match-detail').innerHTML,/нет сохранённого прогноза/);
});

test('demo directory prioritizes score forecasts while leaving older scenarios accessible',()=>{
 const app=controller();app.state.mode='SYNTHETIC_DEMO';
 const demo={source_mode:'SYNTHETIC_DEMO',status:'COMPLETED'};
 const old=forecast({...demo,analysis_session_id:'old',current_decision:{
  ...forecast().current_decision,model_kind:'cohort_prior_no_meta_v1'
 }});
 const scored=forecast({...demo,analysis_session_id:'scored'});
 app.state.sessions=[old,scored,{...scored,analysis_session_id:'earlier'}];
 app.renderList();
 assert.deepEqual(Array.from(app.directoryRows(),x=>x.analysis_session_id),['scored','earlier','old']);
 const html=app.nodes.get('#session-list').innerHTML;
 assert.match(html,/Прогноз по счёту.*Без прогноза по счёту/s);
 assert.equal(app.state.sessions[0].analysis_session_id,'old');
});

test('missing job deep link stops polling and clears the previous match on both tabs',async()=>{
 const app=controller({manualTimers:true,fetcher:()=>{throw Object.assign(new Error(),{status:404});}});
 await app.selectJob(jobId,false);
 for(const key of ['#match-detail','#history-detail'])assert.match(app.nodes.get(key).innerHTML,/Расчёт не найден/);
 assert.equal(app.calls.length,1);assert.equal(app.timers.size,0);
});

test('system-only refresh loads service status and respects the current tracking cap',async()=>{
 const app=controller({fetcher:()=>({live_tracking:{active_matches:2,max_matches:5}})});
 app.state.tab='system';await app.refresh();
 assert.deepEqual(app.calls.map(c=>c.url),['/api/v1/system']);
 assert.match(app.nodes.get('#system-detail').innerHTML,/2 из 5/);assert.equal(app.state.connected,true);
});

test('expanded System coverage refreshes independently and discards a failed report',async()=>{
 let resolveCoverage;
 const app=controller({fetcher:url=>url.endsWith('/coverage')?new Promise(resolve=>{resolveCoverage=resolve;}):{heartbeats:[]}});
 app.state.tab='system';await app.refresh();
 const system=app.nodes.get('#system-detail');
 system.querySelector=selector=>selector.includes('system-json')?{open:true}:null;
 await app.refresh();await app.refresh();
 assert.equal(app.calls.filter(c=>c.url.endsWith('/coverage')).length,1);
 resolveCoverage({source:'steam',status:'available',total_rows:19});
 await new Promise(resolve=>setImmediate(resolve));
 assert.match(system.innerHTML,/Наблюдений — 19/);
 await app.refresh();resolveCoverage(Promise.reject(new Error('coverage timeout')));
 await new Promise(resolve=>setImmediate(resolve));
 assert.match(system.innerHTML,/Сведения об ответах источников пока недоступны/);
 assert.doesNotMatch(system.innerHTML,/Наблюдений — 19/);
 assert.equal(app.state.connected,true);
});

test('range input moves the cursor and announces the exact saved snapshot',()=>{
 const app=controller(),fields=new Map(),attrs=new Map();
 const previous={classList:{remove(name){assert.equal(name,'selected');}}};
 let selected=false;
 const point={dataset:{time:'8:28',score:'4 : 5',radiant:'65,3%',dire:'34,7%',provenance:'Steam · 16:00 UTC',description:'Снимок 2 из 3, 8:28, счёт 4 : 5, Radiant 65,3%, Dire 34,7%, Steam · 16:00 UTC'},
  getAttribute(name){assert.equal(name,'cx');return '147';},classList:{add(){selected=true;}}};
 const guide={setAttribute:(key,value)=>attrs.set(key,value)};
 const chart={querySelector(query){
  if(query==='[data-chart-index="1"]')return point;
  if(query==='.chart-point.selected')return previous;
  if(query==='.chart-cursor')return guide;
  const target={};fields.set(query,target);return target;
 }};
 const slider={value:'1',max:'2',matches:selector=>selector==='[data-chart-slider]',closest:()=>chart,
  setAttribute:(key,value)=>attrs.set(key,value)};
 app.events.get('document:input')({target:slider});
 assert.equal(selected,true);assert.equal(attrs.get('x1'),'147');assert.equal(attrs.get('x2'),'147');
 assert.equal(attrs.get('aria-valuetext'),point.dataset.description);
 assert.equal(fields.get('[data-chart-position]').textContent,'2 из 3');
 assert.equal(fields.get('[data-chart-selected]').textContent,'8:28 · 65,3%');
 for(const field of ['time','score','radiant','dire','provenance'])assert.equal(fields.get('[data-chart-'+field+']').textContent,point.dataset[field]);
});

test('history shows the final status of an unavailable job',()=>{
 const app=controller();app.state.selectedJob=jobId;app.state.job=job('UNAVAILABLE',{reason:'unsupported_clock_phase'});
 app.renderHistory();assert.match(app.nodes.get('#history-detail').innerHTML,/Расчёт недоступен/);
 assert.doesNotMatch(app.nodes.get('#history-detail').innerHTML,/ещё не готов/);
});

test('OpenDota links resolve by exact host and numeric ID; malformed searches never return unrelated rows',async()=>{
 const id='9145493523';
 for(const value of ['https://www.opendota.com/matches/'+id,'opendota.com/matches/'+id+'/overview?tab=1#players','#'+id]){
  const app=controller({manualTimers:true,fetcher:()=>({match_id:id,imported_match:importedFixture(id)})});
  app.events.get('#search:paste')({clipboardData:{getData:()=>value}});
  app.events.get('#search:input')({target:{value},inputType:'insertFromPaste'});
  app.runTimer(220);await nextTick();
  assert.deepEqual(app.calls.map(c=>c.url),['/api/v1/matches/'+id+'/lookup']);
 }
 for(const value of ['0','00','91454O3523','https://opendota.com.invalid/matches/'+id,'https://opendota.com/matches/'+id+'/123']){
  const app=controller({manualTimers:true});
  app.events.get('#search:input')({target:{value}});
  app.events.get('#match-search:submit')({preventDefault(){}});
  assert.equal(app.calls.length,0);assert.match(app.nodes.get('#session-list').innerHTML,/Проверьте номер матча/);
  assert.doesNotMatch(app.nodes.get('#session-list').innerHTML,/data-session=/);
 }
});

test('searching an imported match replaces the previous playable history and its route',async()=>{
 const id='9145493523',session='7f291250-f8e0-5111-8a2b-488da025dbf3';
 const match={...importedFixture(id),radiant_win:false};
 const app=controller({manualTimers:true,fetcher:()=>({match_id:id,imported_match:match})});
 app.state.selected=session;app.state.session=forecast({source_match_id:'9144807143',analysis_session_id:session});
 app.state.history=[{...forecast().current_decision,game_time_s:218}];
 app.renderHistory();assert.match(app.nodes.get('#history-detail').innerHTML,/9144807143/);
 app.events.get('#search:input')({target:{value:id}});app.runTimer(220);await nextTick();
 assert.match(app.nodes.get('#session-list').innerHTML,/Победа Dire/);
 app.state.tab='history';app.writeRoute(true);app.renderHistory();
 assert.match(app.location.hash,new RegExp('q='+id));assert.doesNotMatch(app.location.hash,/session=/);
 const history=app.nodes.get('#history-detail').innerHTML;
 assert.match(history,new RegExp(id));assert.match(history,/Прогноз по драфту/);
 assert.doesNotMatch(history,/9144807143|chart-slider|Матч не выбран/);
 const restored=controller({hash:app.location.hash,fetcher:url=>url.endsWith('/lookup')?{match_id:id,imported_match:match}:{items:[],next_cursor:null}});
 restored.applyRoute();await nextTick();
 assert.match(restored.nodes.get('#history-detail').innerHTML,new RegExp(id));
 assert.equal(restored.calls.some(c=>c.options.method==='POST'),false);
});

test('the prediction timeline precedes both rosters in the match card',()=>{
 const app=controller();app.state.session=forecast();const d={...forecast().current_decision,game_time_s:150,session_seq:1};
 app.state.history=[d,{...d,game_time_s:300,session_seq:2}];app.renderDetail();
 const html=app.nodes.get('#match-detail').innerHTML;
 assert.ok(html.indexOf('data-chart-slider')>=0&&html.indexOf('data-chart-slider')<html.indexOf('class="rosters"'));
});

test('home separates live and archive with no demo data and with explicit as-of labels',()=>{
 const app=controller();app.state.connected=true;
 const online=forecast({source_match_id:'501'});app.state.forecastCatalog={items:[online]};
 app.state.candidates=[candidate({purpose:'ARCHIVED_SNAPSHOT_ESTIMATE',source_match_id:'502'})];
 app.renderList();const html=app.nodes.get('#session-list').innerHTML;
 assert.ok(html.indexOf('Онлайн</h3>')<html.indexOf('#501'));assert.ok(html.indexOf('#501')<html.indexOf('Архив</h3>'));
 assert.ok(html.indexOf('Архив</h3>')<html.indexOf('#502'));assert.match(html,/Счёт в снимке/);
 app.state.mode='SYNTHETIC_DEMO';app.renderList();assert.doesNotMatch(app.nodes.get('#session-list').innerHTML,/Онлайн<\/h3>|#501|#502/);
});

test('empty online explains the source and offers a direct route only to a known archive estimate',()=>{
 const app=controller();app.state.filter='forecast';app.state.connected=true;
 const d={...forecast().current_decision,game_time_s:218,observed_state:{radiant_score:5,dire_score:3},
  source_updated_at:'2026-12-10T12:00:00Z',inferred_at:'2026-12-10T12:00:01Z'};
 const match=forecast({source_match_id:'777',status:'COMPLETED',last_available_prediction:d});app.state.sessions=[match];
 const coverage={status:'available',received_at:new Date().toISOString(),freshness_seconds:180,all_pick_rows:6,fresh_all_pick_rows:0};
 app.state.forecastCatalog={items:[],coverage};app.renderList();
 const list=()=>app.nodes.get('#session-list').innerHTML;
 assert.match(list(),/All Pick \(всего 6\).*3 мин/);assert.match(list(),/data-session="state-session".*Открыть архивный прогноз · #777/);
 assert.equal(app.nodes.get('#directory-columns').hidden,true);
 coverage.all_pick_rows=0;app.renderList();assert.match(list(),/нет игр All Pick/);
 coverage.all_pick_rows=1;coverage.fresh_all_pick_rows=1;coverage.fresh_active_model_eligible_rows=0;
 app.renderList();assert.match(list(),/не подходят для прогноза/);
 coverage.received_at=new Date(Date.now()-600000).toISOString();app.renderList();assert.match(list(),/Ждём обновления OpenDota/);
 app.state.optionalStatus={candidates:'error'};app.renderList();assert.match(list(),/временно недоступен/);
 assert.doesNotMatch(list(),/нет live-прогнозов/);app.state.sessions=[];app.renderList();assert.doesNotMatch(list(),/data-session=/);
});

test('directory highlights the side favoured at the snapshot and handles displayed equality',()=>{
 const app=controller();app.state.connected=true;app.state.filter='forecast';
 const current=forecast();app.state.forecastCatalog={items:[current]};
 current.current_decision.probability_radiant=0.186;app.renderList();
 assert.match(app.nodes.get('#session-list').innerHTML,/data-side="dire">Dire 81,4%/);
 current.current_decision.probability_radiant=0.5;app.renderList();
 assert.match(app.nodes.get('#session-list').innerHTML,/data-side="even">По 50%/);
});

test('observations retain their real provider in list and detail',()=>{
 const app=controller();app.state.connected=true;app.state.filter='forecast';
 for(const [provider,label] of [['steam','Steam'],['opendota','OpenDota'],['valve_ranked','DotaTV · паб'],['valve_league','DotaTV']]){
  const row=forecast({source_provider:provider});app.state.forecastCatalog={items:[row]};
  app.renderList();app.state.session=row;app.renderDetail();
  assert.ok(app.nodes.get('#session-list').innerHTML.includes(label+' · '));
  assert.ok(app.nodes.get('#match-detail').innerHTML.includes('<span>'+label+'</span><time'));
  assert.ok(app.nodes.get('#match-detail').innerHTML.includes('<dt>Источник</dt><dd>'+label+'</dd>'));
  assert.doesNotMatch(app.nodes.get('#page-subtitle').textContent,/OpenDota|Steam/);
 }
 app.state.selectedJob=jobId;
 const selected=job();selected.snapshot.source_provider='steam';app.state.job=selected;
 app.renderDetail();
 assert.match(app.nodes.get('#match-detail').innerHTML,/<span>Steam<\/span><time/);
});

test('empty online separates overlapping provider reports and honors current collector status',()=>{
 const app=controller();app.state.filter='forecast';app.state.connected=true;
 const now=new Date().toISOString();
 const report={status:'available',received_at:now,freshness_seconds:180,all_pick_rows:3,fresh_all_pick_rows:0};
 app.state.forecastCatalog={items:[],coverage:{...report,by_provider:{steam:{...report},opendota:{...report}}}};
 const html=()=>{app.renderList();return app.nodes.get('#session-list').innerHTML;};
 assert.match(html(),/Steam.*всего 3.*OpenDota.*всего 3/);
 assert.doesNotMatch(html(),/всего 6/);
 app.state.system={heartbeats:[{role:'collector',status:'disabled',updated_at:now},{role:'steam_collector',status:'ok',updated_at:now}]};
 assert.match(html(),/Steam.*всего 3.*OpenDota — сбор отключён/);
 assert.doesNotMatch(html(),/ответе OpenDota|обновления OpenDota/);
 app.state.forecastCatalog.coverage.by_provider.steam.received_at=new Date(Date.now()-600000).toISOString();
 assert.match(html(),/Ждём обновления Steam.*OpenDota — сбор отключён/);
 app.state.system.heartbeats[1].status='degraded';
 assert.match(html(),/Steam — ошибка сбора/);
 app.state.system.heartbeats[0].updated_at='2025-01-01T00:00:00Z';
 assert.doesNotMatch(html(),/OpenDota — сбор отключён/);
});

test('effective source expiry redraws the probability, badge and live list without a request',()=>{
 let now=Date.now();
 class Clock extends Date {static now(){return now;}}
 const app=controller({manualTimers:true,dateClass:Clock});app.state.connected=true;app.state.filter='forecast';
 const row=forecast({source_updated_at:new Date(now-30000).toISOString(),
  live_freshness_at:new Date(now-179950).toISOString(),source_provider:'steam'});
 app.state.session=row;app.state.forecastCatalog={items:[row]};app.renderList();app.renderDetail();
 assert.match(app.nodes.get('#match-detail').innerHTML,/class="probability-row"/);
 assert.match(app.nodes.get('#session-list').innerHTML,/#1/);
 now+=51;assert.ok(app.runTimer(51));
 assert.doesNotMatch(app.nodes.get('#match-detail').innerHTML,/class="probability-row"|Наблюдается/);
 assert.match(app.nodes.get('#match-detail').innerHTML,/Устаревший снимок/);
 assert.doesNotMatch(app.nodes.get('#session-list').innerHTML,/#1/);
 assert.equal(app.calls.length,0);
 row.live_freshness_at=new Date(now).toISOString();app.renderDetail();
 app.document.hidden=true;app.events.get('document:visibilitychange')();now+=180001;
 app.document.hidden=false;app.events.get('document:visibilitychange')();
 assert.doesNotMatch(app.nodes.get('#match-detail').innerHTML,/class="probability-row"/);
 assert.equal(app.calls.length,0);
 row.live_freshness_at=null;assert.equal(app.availability(row).available,false);
});

test('mirrored scoreboard and decision show independent sources and selection announces its own time',()=>{
 const app=controller();app.state.connected=true;
 const now=Date.now(),mirrorAt=new Date(now-2000).toISOString(),decisionAt=new Date(now-62000).toISOString();
 const s=forecast({source_provider:'steam',source_updated_at:mirrorAt});
 s.current_decision={...s.current_decision,game_time_s:160,source_provider:'opendota',source_updated_at:decisionAt,session_seq:2};
 app.state.session=s;app.renderDetail();
 const html=app.nodes.get('#match-detail').innerHTML;
 assert.match(html,/Данные для прогноза · OpenDota · [^<]+ UTC/);
 assert.match(html,/class="score-meta"><span>Steam<\/span>/);
 const early={...s.current_decision,session_seq:1,game_time_s:100,source_provider:'steam',source_updated_at:'2026-01-02T03:04:05Z'};
 const chart=app.predictionChart([early,s.current_decision]);
 assert.match(chart,/data-provenance="Steam · [^"]*03:04:05 UTC"/);
 assert.match(chart,/aria-valuetext="[^"]*OpenDota · [^"]* UTC"/);
 assert.match(chart,/data-chart-provenance>OpenDota · /);
 assert.match(app.predictionChart([{...early,source_provider:undefined}]),/Источник не указан · [^<]*03:04:05 UTC/);
});

test('completed lookup labels the saved forecast and browser Back restores focus to search',async()=>{
 const id='9145818949',sid='11111111-2222-4333-8444-555555555555';
 const now=new Date().toISOString();
 const result={...forecast().current_decision,source_updated_at:now,inferred_at:now,game_time_s:123,observed_state:{radiant_score:5,dire_score:3}};
 const row=forecast({analysis_session_id:sid,source_match_id:id,status:'COMPLETED',last_available_prediction:result});
 const route='#matches?mode=LIVE_POLL&filter=forecast&q='+id;
 const app=controller({hash:route,fetcher:url=>url.endsWith('/lookup')?{match_id:id,session_id:sid,known_completed:true,catalog_item:row}:url.includes('/analysis-sessions?')?{items:[row]}:{items:[],heartbeats:[]}});
 app.applyRoute();await new Promise(resolve=>setImmediate(resolve));app.renderList();
 assert.match(app.nodes.get('#session-list').innerHTML,/Открыть архивный прогноз/);
 app.state.detailOpen=true;app.state.selected=sid;app.writeRoute(true);
 app.location.hash=route;app.navigationChanged();
 assert.equal(app.document.activeElement,app.nodes.get('#search'));
});

test('ranked-only live list requires an explicit public ranked lobby and offers younger games first',()=>{
 const app=controller({hash:'#matches?mode=LIVE_POLL&filter=forecast&ranked=1'});
 assert.equal(app.readRoute().rankedOnly,true);
 Object.assign(app.state,{connected:true,filter:'forecast',rankedOnly:true,mode:'LIVE_POLL'});
 const pub=(id,seconds,extra={})=>forecast({identity:'match:'+id,source_match_id:id,game_time_s:seconds,league_id:0,...extra});
 app.state.forecastCatalog={items:[pub('1',1200),pub('2',180),pub('3',100,{league_id:7}),
  pub('4',90,{league_id:undefined}),pub('5',80,{data:{game_mode:22,lobby_type:1}}),
  pub('6',50,{source_updated_at:'2025-01-01T00:00:00Z'})]};
 assert.deepEqual(Array.from(app.directoryRows(),x=>x.source_match_id),['2','1']);
 app.writeRoute(true);
 assert.ok(app.location.hash.includes('ranked=1'));
 app.state.rankedOnly=false;
 assert.ok(app.directoryRows().some(x=>x.source_match_id==='3'));
});
