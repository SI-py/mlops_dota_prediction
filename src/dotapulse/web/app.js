'use strict';
(() => {
const $ = s => document.querySelector(s);
const $$ = s => [...document.querySelectorAll(s)];
const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const num = v => typeof v === 'number' && Number.isFinite(v);
const integer = v => num(v) ? new Intl.NumberFormat('ru-RU').format(v) : '—';
const participants = n => `${n} ${n%100>=11&&n%100<=14?'участников':n%10===1?'участник':n%10>=2&&n%10<=4?'участника':'участников'}`;
const pct = v => num(v) ? `${(v * 100).toFixed(1).replace('.', ',')}%` : '—';
const clock = v => num(v) ? `${v < 0 ? '−' : ''}${Math.floor(Math.abs(v) / 60)}:${String(Math.floor(Math.abs(v) % 60)).padStart(2, '0')}` : '—';
const date = v => v && Number.isFinite(Date.parse(v)) ? new Date(v).toLocaleString('ru-RU', {timeZone:'UTC',day:'2-digit',month:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit'}) + ' UTC' : 'неизвестно';
const relativeDay = new Intl.RelativeTimeFormat('ru', {numeric:'always'});
const age = v => !num(v) ? 'возраст неизвестен' : v < 60 ? `${Math.floor(v)} с назад` : v < 3600 ? `${Math.floor(v / 60)} мин назад` : v < 86400 ? `${Math.floor(v / 3600)} ч назад` : relativeDay.format(-Math.floor(v / 86400),'day');
const reasons = {SOURCE_FRESHNESS_UNKNOWN:'Свежесть источника неизвестна',SOURCE_STALE:'Источник давно не обновлялся',MISSING:'Матч отсутствует в текущем каталоге',insufficient_cohort_support:'Недостаточно завершённых матчей подходящего режима',MODEL_UNAVAILABLE:'Модель недоступна',INCOMPLETE_DRAFT:'Составы команд неполные',SOURCE_CONFLICT:'Конфликт данных источника'};
Object.assign(reasons,{analysis_superseded:'Для матча запущена новая версия анализа',API_UNAVAILABLE:'Нет связи с API',prediction_model_mismatch:'Версия оценки не соответствует наблюдению',invalid_probability:'Оценка не прошла проверку',source_freshness_unknown:'Свежесть источника неизвестна',invalid_source_timestamp:'Время источника неизвестно',analysis_session_not_started:'Обработка наблюдения ещё не началась',forecast_closed:'Наблюдение завершено',state_model_not_bound:'Эта сессия использует предыдущую модель',awaiting_prediction:'Обрабатывается новое наблюдение',missing_or_invalid_live_scores:'Текущий счёт отсутствует или некорректен',invalid_roster:'Составы команд не прошли проверку',NO_ANALYSIS_SESSION:'Для этого наблюдения прогноз не рассчитывался',AWAITING_CURRENT_OBSERVATION:'Новое наблюдение ещё не обработано моделью',unknown_hero:'Герой вне словаря закреплённой модели',unsupported_cohort:'Режим матча не поддерживается моделью',incomplete_or_duplicate_roster:'Неполный состав или повторяющиеся герои',invalid_team_roster:'Некорректное распределение героев по командам',unsupported_game_time:'Игровое время вне поддерживаемого диапазона',pregame:'Игра ещё не началась',future_source_timestamp:'Время источника находится в будущем',missing_positive_match_id:'Источник не передал корректный номер матча',unsupported_clock_phase:'Этап игры не поддерживается',known_training_outcome:'Матч уже входил в обучающую выборку',known_completed_outcome:'Исход матча уже известен',model_not_promoted:'Модель не допущена к публикации оценок',unsupported_model_patch:'Версия игры не поддерживается моделью',meta_unavailable:'Подходящая игровая мета недоступна',target_in_meta:'Матч присутствует в данных игровой меты',unknown_or_incompatible_patch:'Версия игры неизвестна или несовместима',calendar_contract_mismatch:'Игровая мета не соответствует календарю версий',reconstructed_meta_not_live:'Архивная мета неприменима к текущему наблюдению',meta_published_after_binding:'Мета опубликована после закрепления модели',invalid_meta_snapshot:'Снимок игровой меты не прошёл проверку',invalid_features:'Недостаточно корректных признаков',prospective_holdout_pending:'Проверка на будущих матчах ещё не завершена'});
Object.assign(reasons,{CAPACITY_LIMITED:'Все места для отслеживания матчей заняты.',live_tracking_capacity:'Все места для отслеживания матчей заняты.',prediction_queue_full:'Очередь расчётов заполнена.'});
function trackingCount(){
 const capacity=state.system?.live_tracking;
 return Number.isInteger(capacity?.active_matches)&&Number.isInteger(capacity?.max_matches)&&capacity.max_matches>0?`${capacity.active_matches} из ${capacity.max_matches}`:'';
}
const reason = v => reasons[v] || (v?'Наблюдение не прошло проверку. Код причины — в технических деталях.':'Ожидается обработка наблюдения');
const sourceAge = s => {const t=Date.parse(s?.source_updated_at);return Number.isFinite(t)?Math.max(0,(Date.now()-t)/1000):num(s?.source_age_s)?s.source_age_s+Math.max(0,(Date.now()-(s._seenAt||Date.now()))/1000):null;};
const read = k => { try { return localStorage.getItem(k); } catch { return null; } };
const save = (k,v) => { try { if (v === null) localStorage.removeItem(k); else localStorage.setItem(k,v); } catch {} };
const jobCache=new Map(),jobRequests=new Map();
const validUUID=v=>typeof v==='string'&&/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(v);
const state = {rankedOnly:false,candidates:[],selectedJob:null,job:null,jobError:false,mode:'LIVE_POLL',tab:'matches',filter:'available',assessment:'all',search:'',sessions:[],restorePending:true,detailOpen:false,selectedCatalog:null,directoryOpen:true,sessionLimit:100,next:null,selected:null,session:null,history:[],historyMore:false,historyCursor:0,system:null,catalog:null,allPickCatalog:null,forecastCatalog:null,heroes:{},busy:false,detailBusy:false,epoch:0,detailEpoch:0,connected:false,lastSuccess:null,creating:false,pendingDemo:null,demoKey:read('dp-demo-key')};
async function api(path, options = {}) {
 const timeout = new AbortController();
 const timer = setTimeout(() => timeout.abort(), path.endsWith('/import') ? 40000 : 15000);
 try { const response = await fetch('/api' + path, {...options,signal:options.signal || timeout.signal,headers:{Accept:'application/json',...options.headers},cache:'no-store'}); if (!response.ok) {const error=new Error(`HTTP ${response.status}`);error.status=response.status;
 if(response.status===429&&path.endsWith('/jobs')){const body=await response.json().catch(()=>null);error.code=body?.detail==='live_tracking_capacity'?'live_tracking_capacity':'prediction_queue_full';}
 throw error;} return await response.json(); } finally {clearTimeout(timer);}
}
const liveWindowMs=180000;
function liveTime(s){
 if(!s)return NaN;
 const source=Date.parse(s.source_updated_at);
 if(s.live_freshness_at!==undefined){
  const confirmed=Date.parse(s.live_freshness_at);
  return Number.isFinite(confirmed)&&confirmed<=Date.now()?Math.min(source,confirmed):NaN;
 }
 return source;
}
let expiryTimer=null,scheduledExpiry=null;
function refreshVisibleFreshness(){
 if(document.hidden)return;
 renderList();
 if(state.session||state.selectedJob)renderDetail();
}
function scheduleFreshnessExpiry(){
 let next=Infinity;
 if(!document.hidden&&state.mode==='LIVE_POLL'){
  const now=Date.now();
  const games=[state.session,state.job?.snapshot,matchLookup?.data?.catalog_item,...state.candidates,
   ...state.sessions,...[state.catalog,state.allPickCatalog,state.forecastCatalog].flatMap(c=>c?.items||[])];
  for(const s of games){
   if(!s||s.present===false||completed(s)||s.purpose==='ARCHIVED_SNAPSHOT_ESTIMATE')continue;
   const source=liveTime(s),expiry=source+liveWindowMs+1;
   if(source<=now&&expiry>now)next=Math.min(next,expiry);
  }
 }
 if(scheduledExpiry===next)return;
 clearTimeout(expiryTimer);scheduledExpiry=next;
 if(Number.isFinite(next))expiryTimer=setTimeout(()=>{
  scheduledExpiry=null;expiryTimer=null;refreshVisibleFreshness();
 },Math.max(0,next-Date.now()));
}
function decisionProvenance(d){
 const name=d?.source_mode==='SYNTHETIC_DEMO'?'Синтетическое демо':providerName({source_provider:d?.source_provider});
 return name+' · '+(Number.isFinite(Date.parse(d?.source_updated_at))?date(d.source_updated_at):'время неизвестно');
}
function providerName(s){
 if(s?.source_mode==='SYNTHETIC_DEMO')return 'Синтетическое демо';
 if(s?.source_provider==='valve_ranked')return 'DotaTV · паб';
 if(s?.source_provider==='valve_league')return 'DotaTV';
 if(s?.source_provider==='steam')return 'Steam';
 if(s?.source_provider==='opendota'||(s?.source_mode==='LIVE_POLL'&&s.source_provider===undefined))return 'OpenDota';
 return 'Источник не указан';
}
function estimateProvider(s,estimate){
 if(!estimate||s.source_mode==='SYNTHETIC_DEMO')return providerName(s);
 if(estimate.source_provider)return providerName(estimate);
 if(!s.source_provider||Date.parse(estimate.source_updated_at)===Date.parse(s.source_updated_at))return providerName(s);
 return 'Источник не указан';
}
function allPick(s){return [1,22].includes(s?.data?.game_mode);}
function completed(s) {return s?.known_completed===true || ['COMPLETED','COMPLETED_CONFIRMED'].includes(s?.status) || s?.outcome_status === 'CONFIRMED' || Boolean(s?.forecast_closed_at);}
function status(s) {
 if(s?.known_completed===true)return {label:'Завершён',tone:'neutral'};
 if (s?.outcome_status === 'CONFIRMED') return {label:'Завершён',tone:'neutral'};
 if (completed(s)) return {label:'Завершён',tone:'neutral'};
 if (s?.status === 'PAUSED') return {label:'На паузе',tone:'warn'};
 if (s?.status === 'STOPPED') return {label:'Остановлено',tone:'neutral'};
 if (s?.status === 'QUARANTINED') return {label:'Данные на проверке',tone:'warn'};
 if (s?.present===false) return {label:'Нет в каталоге',tone:'neutral'};
 if (!Number.isFinite(liveTime(s))||Date.parse(s.source_updated_at)>Date.now()) return {label:'Свежесть неизвестна',tone:'warn'};
 if (s.eligibility_reason==='SOURCE_STALE'||Date.now()-liveTime(s)>liveWindowMs) return {label:'Устаревший снимок',tone:'warn'};
 if (s?.eligibility_reason==='SOURCE_CONFLICT') return {label:'Данные на проверке',tone:'warn'};
 return {label:s?.source_mode === 'SYNTHETIC_DEMO' ? 'Демо выполняется' : 'Наблюдается',tone:''};
}
const badge = (text,tone='') => `<span class="badge ${tone}">${esc(text)}</span>`;
function connection(ok) {state.connected=ok;$('#connection').className='connection '+(ok?'ok':'offline');$('#connection').innerHTML=`<i></i>${ok?'Подключено':'Нет связи'}`;}
function setError(text) {const el=$('#api-alert');el.hidden=!text;el.textContent=text || '';}
function renderModes() {
 $('#submit-match-search').hidden=state.mode!=='LIVE_POLL';
 $$('[data-mode]').forEach(b=>{const on=b.dataset.mode===state.mode;b.classList.toggle('active',on);b.setAttribute('aria-pressed',String(on));});
 $('#demo-banner').hidden=state.mode!=='SYNTHETIC_DEMO';
 $$('[data-filter]').forEach(b=>{b.hidden=false;b.classList.toggle('active',b.dataset.filter===state.filter);b.setAttribute('aria-pressed',String(b.dataset.filter===state.filter));});

}
function setTab(tab,push=true) {
 const leavingSystem=state.tab==='system'&&tab!=='system';
 if (tab !== 'matches' && matchLookup) matchLookup.submitted = false;
 state.tab=['matches','history','system'].includes(tab)?tab:'matches';
 const names={matches:'Матчи',history:'История',system:'Система'};
 $$('[data-tab]').forEach(b=>{b.classList.toggle('active',b.dataset.tab===state.tab);b.setAttribute('aria-current',b.dataset.tab===state.tab?'page':'false');});
 Object.keys(names).forEach(k=>$('#view-'+k).hidden=k!==state.tab);
 $('#page-title').textContent=names[state.tab];
 $('#page-subtitle').textContent={matches:state.mode==='LIVE_POLL'?'Счёт и составы команд':'Синтетические сценарии',history:'Сохранённые наблюдения',system:'Состояние сервисов и модели'}[state.tab];
 if(state.tab==='history')renderHistory();
 if(push)writeRoute(true);
 if(leavingSystem)void refresh();
}
function renderDirectory() {
 $('.directory').hidden=state.detailOpen;
 $('#detail-view').hidden=!state.detailOpen;
}
function showList(focus=false){state.excludedCatalog=false;state.detailOpen=false;save('dp-open-view',null);setTab('matches',false);writeRoute(true);renderDirectory();if(focus)$('#search').focus();}
// A numeric query searches the full saved catalog independently of directory pagination.
let matchLookup = null;
let lookupTimer = null;
const importsInFlight = new Map();
let autoImportTimer = null;
let pastedMatchId = null;
function parseMatchId(text) {
 const query = text.trim();
 const id = /^#?\s*([1-9]\d{0,19})$/.exec(query);
 if(id)return id[1];
 // Extract only the numeric ID. Every lookup still goes to our own API.
 const link = /^(?:https?:\/\/)?(?:www\.)?opendota\.com\/matches\/([1-9]\d{0,19})(?:\/[a-z][a-z0-9-]*)?\/?(?:[?#][^\s]*)?$/i.exec(query);
 return link?.[1]||null;
}
function searchedMatchId() {
 return state.mode==='LIVE_POLL'?parseMatchId(state.search):null;
}
function isSelectedLookup(request) {
 return request === matchLookup && request.epoch === state.epoch && request.id === searchedMatchId();
}
function canImport(request) {
 const data = request.data;
 return request.status === 'missing' || (request.status === 'found' && data?.known_completed &&
  !data.catalog_item && !data.session_id && !data.job_id && !data.imported_match);
}
function validImport(match, id) {
 return match?.match_id === id && match.source === 'opendota' && Array.isArray(match.players) &&
  match.prediction?.forecast_origin === 'POST_HOC_DRAFT_ESTIMATE' &&
  ['AVAILABLE', 'UNAVAILABLE'].includes(match.prediction.status) && match.prediction.current_forecast === false;
}
async function fetchImportedMatch(request) {
 if (!isSelectedLookup(request) || state.tab !== 'matches' || state.detailOpen ||
     ['loading','pending'].includes(request.importStatus)) return;
 const {id} = request;
 request.importStatus = 'loading';
 renderList();
 try {
  if (!importsInFlight.has(id)) {
   const promise = api('/v1/matches/' + id + '/import', {
    method:'POST', headers:{'Idempotency-Key':id}
   }).finally(() => importsInFlight.delete(id));
   importsInFlight.set(id, promise);
  }
  const match = await importsInFlight.get(id);
  if (!isSelectedLookup(request)) return;
  if (!validImport(match, id)) throw new Error('Invalid imported match');
  request.data = {...request.data, match_id:id, imported_match:match, import_refresh_due:false};
  request.status = 'found';
  request.importStatus = 'ready';
 } catch (error) {
  if (!isSelectedLookup(request)) return;
  if (error.status === 409) {
   request.importStatus = 'pending';
   renderList();
   void pollExistingImport(request);
   return;
  }
  const statuses = {404:'absent', 429:'limited', 502:'upstream', 503:'busy', 504:'upstream'};
  request.importStatus = statuses[error.status] || 'offline';
 }
 if (isSelectedLookup(request)) renderList();
}
async function pollExistingImport(request) {
 for (const delay of [1000,2000,4000,8000,16000]) {
  await new Promise(resolve => setTimeout(resolve, delay));
  if (!isSelectedLookup(request)) return;
  if (state.tab !== 'matches' || state.detailOpen) {request.importStatus = 'busy';renderList();return;}
  try {
   const data = await api('/v1/matches/' + request.id + '/lookup');
   if (!isSelectedLookup(request)) return;
   if (!validImport(data?.imported_match, request.id) || data.import_refresh_due) continue;
   request.data = data;
   request.status = 'found';
   request.importStatus = 'ready';
   renderList();
   return;
  } catch (error) {
   if (!isSelectedLookup(request)) return;
   if (error.status === 404) continue;
   request.importStatus = error.status === 429 ? 'limited' : 'offline';
   renderList();
   return;
  }
 }
 if (isSelectedLookup(request)) {request.importStatus = 'busy';renderList();}
}
function submitMatchSearch() {
 clearTimeout(autoImportTimer);
 const id = searchedMatchId();
 if (!id) return;
 if (!matchLookup || !isSelectedLookup(matchLookup) || matchLookup.status === 'error') {
  scheduleLookup(true, true);
  return;
 }
 matchLookup.submitted = true;
 if (canImport(matchLookup)) void fetchImportedMatch(matchLookup);
}
function scheduleLookup(immediate=false, submitted=false) {
 clearTimeout(autoImportTimer);
 clearTimeout(lookupTimer);
 const id = searchedMatchId();
 matchLookup = null;
 if (!id) return;
 const request = {id, epoch:state.epoch, status:'loading', submitted};
 matchLookup = request;
 const run = async () => {
  try {
   const result = await api('/v1/matches/' + id + '/lookup');
   if (result?.match_id !== id || (result.catalog_item && String(result.catalog_item.source_match_id) !== id) ||
       (result.imported_match && !validImport(result.imported_match, id))) throw new Error('Invalid match');
   request.data = result;
   request.status = 'found';
  } catch (error) {
   request.status = error.status === 404 ? 'missing' : 'error';
  }
  if (!isSelectedLookup(request)) return;
  if (request.submitted && canImport(request)) {await fetchImportedMatch(request);return;}
  renderList();
  restoreCatalogRoute();
 };
 if (immediate) void run();
 else lookupTimer = setTimeout(run, 220);
}
const importMessages = {
  loading:'Загружаем матч из OpenDota…',
  pending:'Матч уже загружается. Проверяем результат…',
  absent:'OpenDota пока не опубликовала матч с этим ID.',
  limited:'Достигнут лимит запросов OpenDota. Повторите поиск позже.',
  upstream:'OpenDota сейчас не отвечает.',
  busy:'Сервис загрузки сейчас недоступен.',
  offline:'Не удалось получить ответ от сервера.'
};
function importPrompt(request) {
 const pending = ['loading','pending'].includes(request.importStatus);
 const button = pending ? '' : '<button type="button" class="secondary" data-import-match>' +
  (request.importStatus ? 'Повторить поиск' : 'Найти в OpenDota') + '</button>';
 const title = request.importStatus || request.data?.known_completed ? 'Матч #' + request.id :
  'Матч #' + request.id + ' не найден в DotaPulse';
 const message = importMessages[request.importStatus] || (request.data?.known_completed ?
  'Снимки для прогноза отсутствуют. Можно загрузить составы из OpenDota.' : 'Можно запросить игру у OpenDota по номеру.');
 return {count:request.data?.known_completed ? 1 : 0,html:'<div class="empty-state" role="status"><h2>' +
  title + '</h2><p>' + message + '</p>' + button + '</div>'};
}
function importedCard(match, request, historyOnly=false) {
 const prediction = match.prediction;
 const p = prediction.probability_radiant;
 const available = prediction.status === 'AVAILABLE' && prediction.model_kind === 'draft_residual_v2' &&
  prediction.quality_claim_permitted === false && num(p) && p >= 0 && p <= 1;
 const unavailableReasons = {
  no_as_of_draft_model:'К началу матча модель по драфту ещё не была доступна.',
  protected_window:'Матч относится к выборке проверки качества.',
  invalid_roster:'OpenDota не передала полный драфт из десяти разных героев.'
 };
 const estimate = available ?
  '<div class="retrospective-estimate"><div>' + pct(p) + '<small>Radiant</small></div><div class="archive-dire">' +
  pct(1-p) + '<small>Dire</small></div></div><p class="model-note">Экспериментальная оценка на начало игры по составам и мете. Рассчитана после матча.</p>' :
  '<p class="model-note">Оценка недоступна. ' + esc(unavailableReasons[prediction.reason] || reason(prediction.reason)) + '</p>';
 const score = Number.isInteger(match.radiant_score) && Number.isInteger(match.dire_score) ?
  '<div class="big-score"><span>' + integer(match.radiant_score) + '</span><em>:</em><span>' +
  integer(match.dire_score) + '</span></div>' : '<p class="model-note">Счёт отсутствует</p>';
 const winner=typeof match.radiant_win==='boolean'?`<div class="winner-banner" data-winner="${match.radiant_win?'radiant':'dire'}">Победа ${match.radiant_win?'Radiant':'Dire'}</div>`:'';
 const noTimeline='<p class="model-note">Снимков по ходу этой игры в DotaPulse нет.</p>';
 if(historyOnly)return `<article class="imported-match"><div class="history-match-label"><strong>Матч #${esc(match.match_id)}</strong></div><section class="model-panel"><h3>Прогноз по драфту</h3>${estimate}${noTimeline}</section></article>`;
 const mode = modeName({data:match});
 const updatePending = ['pending','loading'].includes(request.importStatus);
 const refresh = request.data.import_refresh_due ? '<div class="import-update" role="status"><p>' +
  esc(importMessages[request.importStatus] || 'Можно проверить, появились ли полные данные матча.') +
  '</p><button class="secondary" type="button" data-refresh-import' + (updatePending ? ' disabled' : '') +
  '>Обновить данные OpenDota</button></div>' : '';
 return '<article class="imported-match"><div class="detail-heading"><h2>Матч #' + esc(match.match_id) +
  '</h2><span>' + esc(mode) + '</span></div><div class="detail-top"><section class="model-panel"><h3>Прогноз по драфту</h3>' +
  estimate + noTimeline + '</section><section class="scoreboard"><h3>Итоговый счёт</h3>' + score + '<div class="score-teams">Radiant · Dire</div>' + winner + '<p class="context-note">' +
  (num(match.duration_s) ? 'Длительность ' + clock(match.duration_s) + ' · ' : '') +
  'Начало ' + date(match.start_time) + '</p></section></div><div class="section-title"><h2>Герои</h2></div>' +
  '<div class="rosters">' + roster(match.players,0,false) + roster(match.players,1,false) + '</div>' +
  '<p class="context-note"><a href="https://www.opendota.com/matches/' + esc(match.match_id) +
  '" rel="noopener noreferrer" target="_blank">Матч на OpenDota ↗</a></p>' + refresh + '</article>';
}
function lookupView() {
 const id = searchedMatchId();
 if (!id) {
  if(state.mode==='LIVE_POLL'&&state.search.trim())return {count:0,html:'<div class="empty-state" role="status"><h2>Проверьте номер матча</h2><p>Введите ID цифрами, например 9144807143, или вставьте ссылку на матч в OpenDota.</p></div>'};
  return null;
 }
 const result = matchLookup?.id === id && matchLookup.epoch === state.epoch ? matchLookup : null;
 if (!result || result.status === 'loading') return {count:0,html:'<div class="loading-state" role="status">Ищем матч #' + id + '…</div>'};
 if (result.status === 'error') return {count:0,html:'<div class="empty-state" role="status"><h2>Поиск недоступен</h2><button class="secondary" data-retry-lookup>Повторить поиск</button></div>'};
 if (canImport(result)) return importPrompt(result);
 const {data} = result;
 const cat = data.catalog_item;
 const candidate = cat && candidateRows().find(row => row.source_identity === cat.identity && row.source_observation_id === cat.source_observation_id);
 const session = validUUID(data.session_id) ? data.session_id : null;
 const job = validUUID(data.job_id) ? data.job_id : null;
 const liveSession = !data.known_completed && cat && validUUID(cat.analysis_session_id) && availability(cat).available ? cat.analysis_session_id : null;
 const readySession = liveSession || (session && readyArchivedRows().some(row => row.analysis_session_id === session) ? session : null);
 if (data.imported_match && !readySession && !candidate && !job) {
  return {count:1, imported:true, html:importedCard(data.imported_match, result)};
 }
 let target, label;
 if (readySession) {target = 'data-session="' + readySession + '"'; label = liveSession?'Открыть прогноз':'Открыть архивный прогноз';}
 else if (candidate?.purpose === 'CURRENT') {target = 'data-candidate="' + candidate.candidate_id + '"'; label = forecastLabel(candidate);}
 else if (job) {target = 'data-lookup-job="' + job + '"'; label = 'Открыть расчёт';}
 else if (candidate) {target = 'data-candidate="' + candidate.candidate_id + '"'; label = forecastLabel(candidate);}
 else if (session) {target = 'data-session="' + session + '"'; label = 'Открыть матч';}
 else if (cat) {target = 'data-catalog="' + esc(cat.identity) + '"'; label = 'Открыть снимок';}
 else return {count:1,html:'<div class="empty-state"><h2>Матч #' + id + '</h2><p>Матч завершён. Снимки для прогноза отсутствуют.</p></div>'};
 const context = cat ? modeName(cat) : data.known_completed ? 'Завершённый матч' : 'Сохранённый матч';
 return {count:1,html:'<button class="session-button" ' + target + '><span class="row-match"><span class="session-title">#'+id+'</span><span class="row-subtitle">'+esc(context)+'</span></span><span class="row-state">'+esc(label)+'</span></button>'};
}
function catalogRows(combined=false){
 const page=state.filter==='forecast'?state.forecastCatalog:state.filter==='all'?state.catalog:state.allPickCatalog;
 const items=combined?[...(state.catalog?.items||[]),...(state.allPickCatalog?.items||[]),...(state.forecastCatalog?.items||[])]:page?.items||[];
 return [...new Map(items.map((r,i)=>[r.identity||r.source_match_id||i,r])).values()].map((r,i)=>({...r,_catalog:true,_catalogKey:r.identity||String(r.source_match_id||r.source_lobby_id||i),source_mode:'LIVE_POLL',eligibility_reason:r.eligibility_reason||(r.present===false?'MISSING':null)})).sort((a,b)=>Number(b.present!==false)-Number(a.present!==false)||(sourceAge(a)??Infinity)-(sourceAge(b)??Infinity));
}
function catalogRowByKey(key) {
 const listed = catalogRows(true).find(row => row._catalogKey === key);
 if (listed) return listed;
 if (!matchLookup || matchLookup.id !== searchedMatchId() || matchLookup.epoch !== state.epoch) return null;
 const found = matchLookup.data?.catalog_item;
 return found?.identity === key ? {...found, _catalog:true, _catalogKey:key} : null;
}
function readyArchivedRows(){
 const archive=archiveSummaryMap();
 return state.sessions.filter(s=>s.source_mode==='LIVE_POLL'&&completed(s)&&(savedState(s)||archive?.has(s.analysis_session_id))).map(s=>{const item=savedState(s)||archive?.get(s.analysis_session_id)?.latest_available;return availableEstimate(item)?{...s,_archiveEstimate:item,_snapshotProvider:estimateProvider(s,item),data:{...s.data,...item.observed_state},game_time_s:item.game_time_s,source_updated_at:item.source_updated_at}:s;});

}
function catalogProductRow(row){
 if(availability(row).available&&savedDecision(row.current_decision))return row;
 const candidates=candidateRows().filter(c=>String(c.source_match_id)===String(row.source_match_id)&&(!row.source_observation_id||c.source_observation_id===row.source_observation_id));
 return candidates.find(c=>c.purpose==='CURRENT')||readyArchivedRows().find(s=>String(s.source_match_id)===String(row.source_match_id))||candidates.find(c=>c.purpose==='ARCHIVED_SNAPSHOT_ESTIMATE')||row;
}
function onlineRows(catalog,candidates){
 if(!state.connected)return [];
 const ready=catalog.filter(s=>availability(s).available&&savedDecision(s.current_decision));
 const pending=catalog.filter(s=>s.analysis_session_id&&eligibleLive(s)&&availability(s).status==='pending');
 const offered=candidates.filter(s=>s.purpose==='CURRENT'&&!['FAILED','UNAVAILABLE'].includes(s.processing_state));
 return [...ready,...pending,...offered];
}
function directoryRows(){
 const archived=readyArchivedRows(); let rows;
 if(state.mode==='SYNTHETIC_DEMO'){
  rows=state.sessions.filter(s=>s.source_mode==='SYNTHETIC_DEMO');
  // Keep the newest order within each group. Older draft-only demos have no score chart.
  const legacyDemo=s=>completed(s)&&!hasSavedForecast(s);
  rows.sort((a,b)=>Number(legacyDemo(a))-Number(legacyDemo(b)));
  if(['archive','completed'].includes(state.filter))rows=rows.filter(completed);
  if(state.filter==='forecast')rows=rows.filter(s=>!completed(s)&&s.status==='OBSERVING');
 }else if(state.filter==='available'){
  const candidates=candidateRows();
  rows=[...onlineRows(catalogRows(true),candidates),...archived,...candidates.filter(c=>c.purpose==='ARCHIVED_SNAPSHOT_ESTIMATE')];
 }else if(state.filter==='archive')rows=archived;
 else {
  rows=catalogRows();
  if(state.filter==='forecast'){
   rows=onlineRows(rows,candidateRows());
   if(state.rankedOnly)rows=rows.filter(s=>s.data?.game_mode===22&&s.data.lobby_type===7&&s.league_id===0)
    .sort((a,b)=>a.game_time_s-b.game_time_s);
  }
  else if(state.filter==='completed')rows=rows.filter(completed);
  else if(state.filter==='allpick'&&state.mode==='LIVE_POLL')rows=rows.filter(allPick);
  if(state.mode==='LIVE_POLL'&&['allpick','all'].includes(state.filter))rows=rows.map(catalogProductRow);
 }
 const seen=new Set(),unique=rows.filter(s=>{const key=s.source_mode==='SYNTHETIC_DEMO'?s.analysis_session_id:s.source_match_id||s.analysis_session_id||s._catalogKey;if(seen.has(key))return false;seen.add(key);return true;});
 return unique.filter(s=>(String(s.source_match_id||'')+' '+(s.analysis_session_id||'')+' '+(s.source_lobby_id||'')).toLowerCase().includes(state.search.toLowerCase()));
}
function modeName(s){
 if(s.source_mode==='SYNTHETIC_DEMO'){
  if(hasSavedForecast(s))return 'Прогноз по счёту';
  return completed(s)?'Без прогноза по счёту':'Синтетический сценарий';
 }
 const d=s.data||{};
 if(d.game_mode===22&&d.lobby_type===1){if(s.league_id>0||s.source_provider==='valve_league')return 'All Pick · лига'+(Number.isSafeInteger(s.league_id)?' #'+s.league_id:'');return 'Тренировочное лобби · All Draft';}if(d.game_mode===22&&d.lobby_type===7)return 'Рейтинговый All Pick';if(d.game_mode===22)return 'All Draft';if(d.game_mode===1)return 'All Pick';if(d.game_mode===19)return 'Событийный режим';if(d.game_mode===15)return 'Пользовательская игра';return 'Другой режим';}
function freshRanked(s){return s.present!==false&&s.data?.game_mode===22&&s.data?.lobby_type===7&&num(sourceAge(s))&&sourceAge(s)<=180&&!completed(s);}
function standardRoster(s){return s.source_mode==='SYNTHETIC_DEMO'||(s.data?.game_mode===22&&s.data?.lobby_type===7);}
function miniRoster(players,team,pad=true,eager=false){
 const actual=players.filter(p=>p.team===team);const rows=pad?Array.from({length:5},(_,i)=>actual[i]):actual;
 if(!rows.length)return '';
 return `<span class="mini-roster ${team?'dire':''}"><span class="mini-team-label">${team?'D':'R'}</span>${rows.map(player=>{const id=player?.hero_id,h=state.heroes[String(id)],name=h?.name||(id>0?'Герой #'+id:'Герой не указан'),url=/^\/assets\/heroes\/[0-9]+\.png$/.test(h?.portrait||'')?h.portrait:null;return `<span class="mini-hero ${!id?'unassigned':''}" title="${esc(name)}"><span aria-hidden="true">${id>0?'?':'—'}</span>${url?`<img src="${esc(url)}" alt="${esc(name)}" width="96" height="54" loading="${eager?'eager':'lazy'}" decoding="async">`:''}</span>`;}).join('')}</span>`;
}
function availability(s,connected=state.connected){
 const meta=s?.forecast_availability;
 if(completed(s)||meta?.status==='completed')return {status:'completed',reason:meta?.reason,available:false};
 if(s?.present===false||s?.eligibility_reason==='MISSING'||meta?.status==='source_missing')return {status:'source_missing',reason:'MISSING',available:false};
 if(Date.parse(s?.source_updated_at)>Date.now())return {status:'unknown',reason:'future_source_timestamp',available:false};
 if(s?.analysis_current===false)return {status:'not_supported',reason:'analysis_superseded',available:false};
 const seconds=(Date.now()-liveTime(s))/1000;
 if(!num(seconds))return {status:'unknown',reason:'SOURCE_FRESHNESS_UNKNOWN',available:false};
 if(seconds>liveWindowMs/1000||s.eligibility_reason==='SOURCE_STALE')return {status:'stale',reason:'SOURCE_STALE',available:false};
 if(s?.source_mode==='LIVE_POLL'&&!standardRoster(s)){
  const practice=s.data?.game_mode===22&&s.data?.lobby_type===1;
  if(!practice||meta?.scope!=='live_state'||!['current','pending'].includes(meta.status)||meta.can_forecast!==true)return {status:'not_supported',reason:'unsupported_cohort',available:false};
 }
 if(meta?.scope==='live_state'&&typeof meta.status==='string'){
  if(meta.status!=='current')return {status:meta.status,reason:meta.reason,available:false};
  if(!connected)return {status:'unknown',reason:'API_UNAVAILABLE',available:false};
  const decision=s.current_decision;
  if(decision){
   if(s.data?.game_mode===22&&s.data?.lobby_type===1&&decision.out_of_training_cohort!==true)return {status:'not_supported',reason:'unsupported_cohort',available:false};
   if(decision.source_semantic_hash!==s.semantic_hash||typeof s.semantic_hash!=='string')return {status:'pending',reason:'awaiting_prediction',available:false};
   if(decision.model_kind!=='live_score_logistic_v1'||!s.model_release_id||decision.model_release_id!==s.model_release_id)return {status:'unknown',reason:'prediction_model_mismatch',available:false};
   if(decision.prediction_status!=='AVAILABLE'||!num(decision.probability_radiant)||decision.probability_radiant<0||decision.probability_radiant>1)return {status:'unknown',reason:'invalid_probability',available:false};
  }
  return {status:'current',reason:meta.reason,available:meta.available_current_forecast===true};
 }
 if(s?.eligibility_reason)return {status:'not_supported',reason:s.eligibility_reason,available:false};
 const d=s?.current_decision||{},kind=d.model_kind||s?.model_kind;
 if(s?._catalogOnly||(!s?.analysis_session_id&&!s?.current_decision))return {status:'not_supported',reason:'NO_ANALYSIS_SESSION',available:false};
 if(kind!=='live_score_logistic_v1')return {status:'not_supported',reason:'state_model_not_bound',available:false};
 const pending=typeof d.source_semantic_hash==='string'&&typeof s.semantic_hash==='string'?d.source_semantic_hash!==s.semantic_hash:(num(s.next_seq)&&num(d.session_seq)&&s.next_seq-1>d.session_seq)||['radiant_score','dire_score'].some(k=>num(d.observed_state?.[k])&&num(s.data?.[k])&&d.observed_state[k]!==s.data[k])||(num(d.game_time_s)&&num(s.game_time_s)&&d.game_time_s!==s.game_time_s);
 if(pending||!d.prediction_status)return {status:'pending',reason:'awaiting_prediction',available:false};
 if(!connected)return {status:'unknown',reason:'API_UNAVAILABLE',available:false};
 return d.prediction_status==='AVAILABLE'&&num(d.probability_radiant)&&d.probability_radiant>=0&&d.probability_radiant<=1?{status:'current',reason:null,available:true}:{status:'not_supported',reason:d.reason,available:false};
}
function savedDecision(d){return d?.prediction_status==='AVAILABLE'&&d.model_kind==='live_score_logistic_v1'&&num(d.probability_radiant)&&d.probability_radiant>=0&&d.probability_radiant<=1;}
function savedState(s){
 if(!completed(s))return null;
 const d=s?.last_available_prediction||s?.current_decision;
 return savedDecision(d)&&typeof s.model_release_id==='string'&&d.model_release_id===s.model_release_id&&num(d.game_time_s)&&d.game_time_s>=0&&d.game_time_s<=2400&&['radiant_score','dire_score'].every(k=>Number.isInteger(d.observed_state?.[k])&&d.observed_state[k]>=0&&d.observed_state[k]<=200)&&Number.isFinite(Date.parse(d.source_updated_at))&&Number.isFinite(Date.parse(d.inferred_at))?d:null;
}
function hasSavedForecast(s){return s?.has_saved_live_state_forecast===true||savedDecision(s?.last_available_prediction)||savedDecision(s?.current_decision);}
function hasRecordedDecision(s){return [s?.current_decision,s?.last_available_prediction].some(d=>['AVAILABLE','UNAVAILABLE'].includes(d?.prediction_status));}
function availableEstimate(d){return d?.prediction_status==='AVAILABLE'&&num(d.probability_radiant)&&d.probability_radiant>=0&&d.probability_radiant<=1;}
function modelTypeLabel(kind){return /prior|baseline/i.test(kind||'')?'Базовая частота':kind==='live_score_logistic_v1'?'Прогноз по счёту':/draft/i.test(kind||'')?'Оценка драфта':'Оценка модели';}
function archiveSummary(s){const d=s.last_available_prediction||s.current_decision||{};return `${modelTypeLabel(d.model_kind||s.model_kind)}: ${availableEstimate(d)?pct(d.probability_radiant)+' Radiant':'не рассчитана'}`;}
function archiveSummaryMap(){
 const d=state.archiveSummary?.data;
 if(state.mode!=='LIVE_POLL'||state.archiveSummary?.status!=='ready'||d?.status!=='AVAILABLE'||d.model_release_id!==state.system?.active_model?.release_id)return null;
 return new Map(d.items.filter(item=>item.available_count>0).map(item=>[item.analysis_session_id,item]));
}
function renderArchiveControl(){
 const button=$('#archive-assessment'),map=archiveSummaryMap();
 button.hidden=true;
 button.disabled=!map;
 const count=map?state.sessions.filter(s=>completed(s)&&hasRecordedDecision(s)&&map.has(s.analysis_session_id)).length:null;
 button.textContent=map?`С архивной оценкой (${count})`:state.archiveSummary?.status==='loading'?'Проверяем архивные оценки…':'Архивные оценки пока не подтверждены';
 button.setAttribute('aria-pressed',String(state.assessment==='available'));
 button.classList.toggle('active',state.assessment==='available');
}
async function fetchArchiveSummary(){
 const release=state.system?.active_model?.release_id;
 if(state.mode!=='LIVE_POLL'||!release)return;
 const fingerprint=JSON.stringify(state.sessions.map(s=>[s.analysis_session_id,s.status,s.forecast_closed_at,s.source_updated_at,s.current_decision?.session_seq]));
 const key=release+':'+fingerprint,epoch=state.epoch;
 if(state.archiveSummaryKey===key)return;
 state.archiveSummaryKey=key;state.archiveSummary={status:'loading'};renderList();
 const current=()=>state.epoch===epoch&&state.mode==='LIVE_POLL'&&state.archiveSummaryKey===key&&state.system?.active_model?.release_id===release;
 try{
  const data=await api('/v1/retrospective/catalog');
  if(!current())return;
  if(data?.model_release_id!==release||data.forecast_origin!=='POST_HOC_ARCHIVED_INPUT'||data.current_forecast!==false||data.quality_claim_permitted!==false||data.scope!=='latest_200_completed_real_sessions'||!Number.isFinite(Date.parse(data.computed_at))||!['AVAILABLE','UNAVAILABLE'].includes(data.status)||!Array.isArray(data.items)||data.items.some(item=>typeof item.analysis_session_id!=='string'||!Number.isInteger(item.available_count)||item.available_count<0))throw new Error('Invalid retrospective catalog');
  state.archiveSummary={status:'ready',data};renderList();
 }catch{if(current()){state.archiveSummary={status:'error'};state.archiveSummaryKey=null;renderList();}}
}
function eligibleLive(s){const a=availability(s);return state.connected&&!completed(s)&&(standardRoster(s)||(s?.data?.game_mode===22&&s?.data?.lobby_type===1&&s?.forecast_availability?.scope==='live_state'&&s?.forecast_availability?.can_forecast===true))&&(s?.model_kind||s?.current_decision?.model_kind)==='live_score_logistic_v1'&&['current','pending'].includes(a.status)&&s?.forecast_availability?.can_forecast!==false;}
function viewable(s){return Boolean(s&&s.source_mode===state.mode);}
function excludedView(){return '<div class="empty-state"><h2>Снимок не найден</h2><p>В полученном каталоге этого матча нет. Если у него есть сохранённая сессия, откройте ссылку на неё.</p><button class="secondary" data-back-matches>К матчам</button></div>';}
function emptyLiveReason(){return 'Сейчас нет открытых матчей с доступным или рассчитываемым прогнозом. Список обновляется автоматически; записанные решения доступны в истории.';}
function currentCoverage(){return state.forecastCatalog?.coverage||state.allPickCatalog?.coverage||state.catalog?.coverage||null;}
function providerReports(coverage=currentCoverage()){
 if(coverage?.by_provider){
  return ['steam','opendota','valve_ranked','valve_league'].filter(p=>p in coverage.by_provider).map(provider=>({provider,report:coverage.by_provider[provider]}));
 }
 return coverage?[{provider:coverage.source||'opendota',report:coverage}]:[];
}
function collectorStatus(provider){
 const role=provider==='valve_ranked'?'ranked_collector':provider==='valve_league'?'league_collector':provider==='steam'?'steam_collector':'collector';
 const heartbeat=state.system?.heartbeats?.find(h=>h.role===role);
 const age=(Date.now()-Date.parse(heartbeat?.updated_at))/1000;
 return age>=0&&age<=180?heartbeat.status:null;
}
function coverageNote(){
 const reports=providerReports(state.systemCoverage||null);
 if(!reports.length)return 'Сведения об ответах источников пока недоступны.';
 return reports.map(({provider,report})=>{
  const name=providerName({source_provider:provider});
  if(collectorStatus(provider)==='disabled')return name+' — сбор отключён.';
  if(report?.status!=='available')return name+' — время последнего ответа неизвестно.';
  if(provider==='valve_league')return name+' · '+date(report.received_at)+'. Свежих All Pick в выбранных матчах лиг — '+integer(report.fresh_active_model_eligible_rows)+'.';
  return name+' · '+date(report.received_at)+'. Наблюдений — '+integer(report.total_rows)+
   ', All Pick — '+integer(report.all_pick_rows)+', свежих подходящих Ranked All Pick — '+integer(report.fresh_ranked_eligible_rows)+'.';
 }).join(' ');
}
function providerEmptyReason(provider,report){
 const name=providerName({source_provider:provider});
 const status=collectorStatus(provider);
 if(status==='disabled')return name+' — сбор отключён.';
 if(status==='degraded')return name+' — ошибка сбора. Ожидаем следующий ответ.';
 if(report?.status!=='available'||!Number.isFinite(Date.parse(report.received_at)))return name+' — время последнего ответа неизвестно.';
 const seconds=report.freshness_seconds;
 const age=(Date.now()-Date.parse(report.received_at))/1000;
 if(!num(seconds)||age<0)return name+' — свежесть ответа неизвестна.';
 if(age>seconds)return 'Ждём обновления '+name+'. Последний ответ получен '+date(report.received_at)+'.';
 if(report.all_pick_rows===0)return 'В последнем ответе '+name+' нет игр All Pick.';
 if(report.fresh_all_pick_rows===0){
  const window=seconds%60===0?integer(seconds/60)+' мин':integer(seconds)+' с';
  return 'В последнем ответе '+name+' ни у одной игры All Pick (всего '+integer(report.all_pick_rows)+') нет снимка за последние '+window+'.';
 }
 if(provider==='valve_league'&&report.fresh_active_model_eligible_rows===0)return name+' — в выбранных лигах нет свежих подходящих All Pick.';
 if(report.fresh_ranked_eligible_rows===0&&report.fresh_active_model_eligible_rows===0)return name+' — нет свежих подходящих снимков Ranked All Pick.';
 if(report.fresh_active_model_eligible_rows===0)return 'Свежие снимки All Pick из '+name+' не подходят для прогноза по счёту.';
 return name+' — прогноз по последнему ответу пока недоступен.';
}
function rosterSummary(s,eager=false){const players=s.data?.players||[];if(!players.length)return '<span class="row-subtitle">Состав не передан</span>';const full=standardRoster(s)&&players.length===10;return miniRoster(players,0,full,eager)+miniRoster(players,1,full,eager);}
function forecastLabel(s){
 if(s._candidate){const job=jobCache.get(s.candidate_id),status=job?.status||s.processing_state;return ['QUEUED','RUNNING','WAITING_LIVE'].includes(status)?'Рассчитываем':status==='SUCCEEDED'?'Расчёт готов':['FAILED','UNAVAILABLE'].includes(status)?'Расчёт недоступен':'Рассчитать';}
 const a=availability(s);
 if(a.status==='current')return 'Есть прогноз';
 if(a.status==='pending')return 'Расчёт';
 if(completed(s))return s.known_completed||s.outcome_status==='CONFIRMED'?'Завершён':'Наблюдение закрыто';
 if(!state.connected)return 'Последний снимок';
 if(s.present===false)return 'Нет в текущем каталоге';
 return 'Последний снимок';
}

function rowAccessibleName(s,forecast=''){
 const d=s.data||{},name=s.source_mode==='SYNTHETIC_DEMO'?'демо '+String(s.analysis_session_id||'').slice(0,8):'матч '+(s.source_match_id||'без номера');
 return `Открыть ${name}. ${modeName(s)}. Счёт ${integer(d.radiant_score)} : ${integer(d.dire_score)}. ${forecastLabel(s)}. ${forecast?forecast+'. ':''}${completed(s)&&archiveSummaryMap()?.has(s.analysis_session_id)?'Доступен расчёт по архиву. ':''}${s._snapshotProvider||providerName(s)}. Снимок ${age(sourceAge(s))}.`;
}
function emptyLiveState(){
 const status=state.optionalStatus||{};
 if(state.coreFailed||status.forecastCatalog==='error'||status.candidates==='error'){
  return {title:'Каталог онлайн временно недоступен',detail:'Повторяем запрос автоматически.'};
 }
 if(!state.connected||!state.forecastCatalog||status.candidates==='loading'){
  return {title:'Загружаем матчи онлайн…',detail:''};
 }
 if(state.filter==='forecast'&&state.rankedOnly){
  return {title:'Сейчас нет рейтинговых пабов с прогнозом',detail:'Новые All Pick появятся здесь автоматически.'};
 }
 const reports=providerReports();
 const detail=reports.length?reports.map(({provider,report})=>providerEmptyReason(provider,report)).join(' '):
  'Сведения об ответах источников пока недоступны.';
 return {title:'Сейчас нет live-прогнозов',detail};
}

function archiveShortcut(){
 const archive=readyArchivedRows().filter(row=>availableEstimate(row._archiveEstimate));
 const counts=archiveSummaryMap();
 // Prefer a forecast recorded during play. Sequence ranks coverage without claiming a count of available estimates.
 const recorded=archive.filter(row=>savedState(row)?.session_seq>1)
  .sort((a,b)=>b._archiveEstimate.session_seq-a._archiveEstimate.session_seq);
 const match=recorded[0]||archive.find(row=>counts?.get(row.analysis_session_id)?.available_count>1)||archive[0];
 return match?`<button class="secondary" data-session="${esc(match.analysis_session_id)}">Открыть архивный прогноз · #${esc(match.source_match_id)}</button>`:'';
}

const directoryColumns='<span>Матч / режим</span><span>Составы</span><span>Счёт в снимке</span><span>Минута игры</span><span>Прогноз / статус</span>';
function sectionHeading(title,count){
 return `<div class="directory-section-heading"><h3>${title}</h3>${count===null?'':`<small>${integer(count)}</small>`}</div>`;
}
function groupedDirectory(rows){
 const live=[],archive=[];
 for(const row of rows){
  if(completed(row)||row.purpose==='ARCHIVED_SNAPSHOT_ESTIMATE')archive.push(row);
  else live.push(row);
 }
 const columns='<div aria-hidden="true" class="match-table-head">'+directoryColumns+'</div>';
 const empty=live.length?null:emptyLiveState();
 const countKnown=state.connected&&state.forecastCatalog&&state.optionalStatus?.candidates!=='error'&&state.optionalStatus?.forecastCatalog!=='error'&&state.optionalStatus?.candidates!=='loading';
 let html=sectionHeading('Онлайн',live.length||countKnown?live.length:null);
 if(live.length)html+=columns+live.map(directoryRow).join('');
 else html+=`<p class="live-directory-status">${esc(empty.title)}${empty.detail?' · '+esc(empty.detail):''}</p>`;
 const demo=state.system?.starter_demo;
 if(demo?.source_mode==='SYNTHETIC_DEMO'&&validUUID(demo.analysis_session_id)){
  html+=sectionHeading('Демо',null)+`<a class="starter-demo-card" href="#matches?mode=SYNTHETIC_DEMO&amp;session=${demo.analysis_session_id}"><span><strong>Синтетический матч</strong><small>Как меняется вероятность победы, когда меняется счёт</small></span><span class="starter-demo-action">Открыть <span aria-hidden="true">→</span></span></a>`;
 }
 if(archive.length){
  html+=sectionHeading('Архив',archive.length)+columns+archive.map((row,index)=>directoryRow(row,index+live.length)).join('');
 }
 return html;
}

function leadingEstimate(s){
 const item=s._archiveEstimate||s._jobEstimate||(availability(s).available&&savedDecision(s.current_decision)?s.current_decision:null);
 if(!availableEstimate(item))return null;
 const p=item.probability_radiant;
 if(pct(p)===pct(1-p))return {side:'even',text:'По 50%'};
 return p>0.5?{side:'radiant',text:'Radiant '+pct(p)}:{side:'dire',text:'Dire '+pct(1-p)};
}
function directoryRow(s,index){
 const d=s.data||{},cat=s._catalog,candidate=s._candidate,key=candidate?s.candidate_id:cat?s._catalogKey:s.analysis_session_id;
 const estimate=leadingEstimate(s);
 const estimateText=estimate?((completed(s)||s.purpose==='ARCHIVED_SNAPSHOT_ESTIMATE')&&num(s.game_time_s)?'На '+clock(s.game_time_s)+' · ':'')+estimate.text:'';
 const selected=candidate?key===state.selectedJob:cat?key===state.selectedCatalog:key===state.selected;
 return `<button class="session-button ${selected?'selected':''}" ${candidate?'data-candidate':cat?'data-catalog':'data-session'}="${esc(key)}" aria-label="${esc(rowAccessibleName(s,estimateText))}" aria-pressed="${selected}"><span class="row-match"><span class="session-title">${s.source_mode==='SYNTHETIC_DEMO'?'Демо · '+esc(String(s.analysis_session_id).slice(0,8)):'#'+esc(s.source_match_id||'без номера')}</span><span class="row-subtitle">${esc(modeName(s))}</span></span><span class="row-rosters">${rosterSummary(s,index<8)}</span><span class="row-score"><span class="mint">${integer(d.radiant_score)}</span> : <span class="coral">${integer(d.dire_score)}</span></span><span class="row-clock">${clock(s.game_time_s)}</span><span class="row-state"><strong class="${availability(s).status==='current'?'mint':''}">${esc(candidate?forecastLabel(s):completed(s)?'Завершён':forecastLabel(s))}</strong>${candidate&&s.purpose==='ARCHIVED_SNAPSHOT_ESTIMATE'?'<small>Архивный снимок</small>':''}${estimate?`<small class="row-estimate" data-side="${estimate.side}">${estimateText}</small>`:''}<small class="row-description" title="${esc(date(s.source_updated_at))}">${s.source_mode==='SYNTHETIC_DEMO'?'Снимок':esc(s._snapshotProvider||providerName(s))} · ${esc(age(sourceAge(s)))}</small></span></button>`;
}
function renderList() {
 scheduleFreshnessExpiry();
 const focused=document.activeElement?.dataset.session||document.activeElement?.dataset.catalog||document.activeElement?.dataset.candidate;
 if(state.tab==='history'&&!state.session&&!state.selectedJob)renderHistory();
 const lookup=lookupView();
 const rows=lookup?[]:directoryRows();
 $('#ranked-control').hidden=Boolean(lookup)||state.filter!=='forecast'||state.mode!=='LIVE_POLL';
 $('#ranked-only').checked=state.rankedOnly;
 const home=!lookup&&!state.search&&state.filter==='available'&&state.mode==='LIVE_POLL';
 const columns=$('#directory-columns');columns.hidden=Boolean(lookup)||home||!rows.length;
 if(!columns.innerHTML)columns.innerHTML=directoryColumns;
 $('.list-summary').hidden=home;
 $('#match-count').textContent=String(lookup?lookup.count:rows.length);renderDirectory();renderArchiveControl();
 const forecastStatus=state.optionalStatus?.forecastCatalog;
 const connecting=!state.connected&&!state.coreFailed;
 const liveLoading=state.filter==='forecast'&&!state.forecastCatalog&&forecastStatus==='loading';
 const liveError=state.filter==='forecast'&&forecastStatus==='error';
 $('#list-title').textContent=lookup?'Поиск по номеру':{available:'Матчи',allpick:'All Pick',all:'Все режимы',forecast:'Матчи онлайн',archive:'Завершённые',completed:'Завершённые матчи'}[state.filter];
 let listHTML;
 if(lookup)listHTML=lookup.html;
 else if(home)listHTML=groupedDirectory(rows);
 else if(rows.length)listHTML=rows.map(directoryRow).join('');
 else if(state.filter==='forecast'&&state.mode==='LIVE_POLL'&&!state.search){
  const empty=emptyLiveState();
  listHTML=`<div class="empty-state live-empty"><h2>${esc(empty.title)}</h2>${empty.detail?`<p>${esc(empty.detail)}</p>`:''}${archiveShortcut()}</div>`;
 }else listHTML=`<div class="empty-state"><h2>${state.search?'Матчи не найдены':(connecting||liveLoading)?'Загружаем матчи…':liveError?'Каталог онлайн временно недоступен':!state.connected?'Не удалось загрузить матчи':state.filter==='available'?(state.archiveSummary?.status==='loading'?'Загружаем матчи…':'Матчи с расчётом пока недоступны'):state.filter==='forecast'?'Текущих прогнозов сейчас нет':state.filter==='archive'?(state.assessment==='available'&&archiveSummaryMap()?'Матчей с архивной оценкой нет':'Записанных завершённых матчей пока нет'):'Матчей в этом списке пока нет'}</h2><p>${state.search?'Проверьте номер или выберите другой список.':(connecting||liveLoading)?'Загружаем список матчей.':(liveError||!state.connected)?'Следующая попытка через несколько секунд.':state.mode==='SYNTHETIC_DEMO'?'Можно создать синтетический сценарий кнопкой выше.':state.filter==='available'?'Проверяем актуальные и завершённые матчи. Повторите обновление, если список не появился.':state.filter==='forecast'?'Матч появится здесь, когда появится подходящий свежий снимок. Список обновляется автоматически.':state.filter==='archive'?(state.assessment==='available'&&archiveSummaryMap()?'Записанные решения доступны в полном списке завершённых матчей.':'Здесь появятся завершённые матчи с записанными решениями, включая причины отказа от оценки.'):'Источник пока не передал такие матчи.'}</p>${state.filter==='archive'&&state.assessment==='available'?'<button class="secondary" data-show-all-archive>Все завершённые</button>':['forecast','archive'].includes(state.filter)?'<button class="secondary" data-back-matches>Показать матчи</button>':''}</div>`;
 if(state.listHTML!==listHTML){$('#session-list').innerHTML=listHTML;state.listHTML=listHTML;$('#session-list').querySelectorAll('img').forEach(img=>img.addEventListener('error',()=>img.remove(),{once:true}));}
 $('#more-sessions').hidden=state.next===null||(state.mode==='LIVE_POLL'&&!['archive','completed'].includes(state.filter));
 if(lookup)$('#more-sessions').hidden=true;
 if(focused)[...$('#session-list').querySelectorAll('button')].find(b=>(b.dataset.session||b.dataset.catalog||b.dataset.candidate)===focused)?.focus({preventScroll:true});
 $('#source-footer').textContent=state.mode==='SYNTHETIC_DEMO'?'DotaPulse · Синтетическое демо':'DotaPulse';
 if(state.tab==='matches')$('#page-subtitle').textContent=state.mode==='SYNTHETIC_DEMO'?'Синтетические сценарии':'Счёт и составы команд';
 const note=$('#catalog-note');note.textContent=lookup?'Поиск по всем сохранённым матчам.':state.mode==='SYNTHETIC_DEMO'?'Синтетические наблюдения. Не реальные игры.':state.filter==='available'?'':state.filter==='forecast'?(trackingCount()?'Под наблюдением: '+trackingCount()+'.':''):state.filter==='archive'?'Расчёт по снимкам завершённых матчей.':state.filter==='all'?'Последние снимки всех режимов.':'Последние снимки All Pick. Время в строке относится к снимку, не к текущему состоянию игры.';
 note.hidden=!note.textContent;
}

function heroTile(player) {
 const id=player?.hero_id;const hero=state.heroes[String(id)];const name=hero?.name || (id>0?`Герой #${id}`:'Герой не указан');
 const portrait=typeof hero?.portrait==='string' && /^\/assets\/heroes\/[0-9]+\.png$/.test(hero.portrait)?hero.portrait:null;
 return `<div class="hero"><div class="portrait"><span aria-hidden="true">${id>0?'◇':'—'}</span>${portrait?`<img src="${esc(portrait)}" alt="${esc(name)}" loading="lazy">`:''}</div><p class="hero-name" title="${esc(name)}">${esc(name)}</p></div>`;
}
function roster(players,team,pad=true) {
 const rows=players.filter(p=>p.team===team);
 const tiles=(pad?Array.from({length:5},(_,i)=>rows[i]):rows).map(heroTile);
 const names=rows.map(p=>state.heroes[String(p.hero_id)]?.name||(p.hero_id>0?`Герой #${p.hero_id}`:'Герой не указан')).map(esc);
 if(!rows.length&&!pad)return `<div class="roster-unreported"><span>${team?'Dire':'Radiant'}</span><p>Источник не передал участников этой стороны.</p></div>`;
 return `<div class="${team?'dire':''}"><div class="roster-head ${team?'dire':''}"><span>${team?'DIRE':'RADIANT'}</span><span>${pad?rows.length+' / 5 героев':participants(rows.length)}</span></div><div class="hero-grid ${pad?'':'actual-roster'}">${tiles.join('')}</div><details class="roster-names" data-detail="roster-${team}"><summary>Все имена героев</summary><p>${names.join(' · ')||'Состав пока неизвестен'}</p></details></div>`;
}

const jobPending=status=>['QUEUED','RUNNING','WAITING_LIVE'].includes(status);
function candidateRows(){
 const now=Date.now();
 return (state.candidates||[]).filter(candidate=>{
  if(!validUUID(candidate.candidate_id)||candidate.source_mode!=='LIVE_POLL')return false;
  if(candidate.purpose==='ARCHIVED_SNAPSHOT_ESTIMATE')return true;
  const ageMs=now-liveTime(candidate);
  return candidate.purpose==='CURRENT'&&ageMs>=0&&ageMs<=liveWindowMs;
 }).map(candidate=>{
  const estimate=jobEstimate(jobCache.get(candidate.candidate_id));
  if(!estimate)return {...candidate,_candidate:true,_jobEstimate:null};
  return {...candidate,_candidate:true,_jobEstimate:estimate,
   data:{...candidate.data,...estimate.observed_state},
   game_time_s:estimate.game_time_s,source_updated_at:estimate.source_updated_at};
 }).sort((a,b)=>Number(b.purpose==='CURRENT')-Number(a.purpose==='CURRENT'));
}
function validJob(job,id){return job&&job.job_id===id&&['CURRENT','ARCHIVED_SNAPSHOT_ESTIMATE'].includes(job.purpose)&&['QUEUED','RUNNING','WAITING_LIVE','SUCCEEDED','UNAVAILABLE','FAILED'].includes(job.status)&&typeof job.model_release_id==='string'&&job.snapshot?.source_mode==='LIVE_POLL';}
function jobEstimate(job){
 const d=job?.result;
 if(job?.status!=='SUCCEEDED'||!savedDecision(d)||d.model_release_id!==job.model_release_id||!num(d.game_time_s)||d.game_time_s<0||d.game_time_s>2400||!['radiant_score','dire_score'].every(k=>Number.isInteger(d.observed_state?.[k])&&d.observed_state[k]>=0&&d.observed_state[k]<=200)||!Number.isFinite(Date.parse(d.source_updated_at)))return null;
 if(job.purpose==='ARCHIVED_SNAPSHOT_ESTIMATE'){
  const snapshot=job.snapshot;
  const sameInput=typeof snapshot?.semantic_hash==='string'&&d.source_semantic_hash===snapshot.semantic_hash&&d.game_time_s===snapshot.game_time_s&&['radiant_score','dire_score'].every(k=>d.observed_state[k]===snapshot.data?.[k])&&Date.parse(d.source_updated_at)===Date.parse(snapshot.source_updated_at);
  return sameInput&&d.forecast_origin==='ARCHIVED_SNAPSHOT_ESTIMATE'&&d.current_forecast===false&&d.quality_claim_permitted===false?d:null;
 }
 const snapshot={...job.snapshot,model_release_id:job.model_release_id,current_decision:d,forecast_availability:job.forecast_availability};
 return job.forecast_availability?.scope==='live_state'&&job.forecast_availability.status==='current'&&availability(snapshot,job._verified===true).available?d:null;
}
function jobPanel(){
 const job=state.job,d=jobEstimate(job),archived=(job?.purpose||state.session?.purpose)==='ARCHIVED_SNAPSHOT_ESTIMATE';
 let content;
 if(d)content=`<div class="model-heading"><h2>Вероятность победы</h2>${badge('Экспериментальная модель','warn')}</div><div class="retrospective-estimate"><div>${pct(d.probability_radiant)}<small>Radiant</small></div><div class="archive-dire">${pct(1-d.probability_radiant)}<small>Dire</small></div></div><p class="context-note">${archived?'Расчёт по архивному снимку':'По текущему снимку матча'}</p><p class="model-note">${esc(decisionProvenance(d))}</p>${d.out_of_training_cohort===true?'<p class="context-note amber">Вне обучающего режима: экспериментальная оценка</p>':''}`;
 else if(state.jobError==='job_unavailable')content='<h2>Расчёт не найден</h2><p class="model-note">Откройте матч из каталога, чтобы проверить доступные снимки.</p><button class="text-button" data-back-matches>К матчам</button>';
 else if(typeof state.jobError==='string')content=`<h2>${esc(reason(state.jobError))}</h2><p class="model-note">Попробуйте запустить расчёт позже.</p><button class="text-button" data-retry-job>Повторить запрос</button>`;
 else if(state.jobError)content='<h2>Не удалось проверить расчёт</h2><p class="model-note">Повторите проверку этой задачи.</p><button class="text-button" data-check-job>Проверить</button><button class="text-button" data-retry-job>Повторить запрос</button>';
 else if(!job||jobPending(job.status))content='<h2>Рассчитываем вероятность</h2><p class="model-note" role="status" aria-live="polite">Ожидаем результат расчёта.</p>';
 else content=`<h2>Расчёт недоступен</h2><p class="model-note">${esc(retrospectiveReasons[job.reason||job.result?.reason]||reason(job.reason||job.result?.reason||'SOURCE_STALE'))}</p><button class="text-button" data-check-job>Проверить</button>`;
 return `<section class="model-panel job-panel">${content}</section>`;
}
function renderJobDetail(){
 scheduleFreshnessExpiry();
 const job=state.job,s=job?.snapshot||state.session;
 if(!s){
  for(const panel of ['#match-detail','#history-detail'])replacePreservingDetails($(panel),jobPanel());
  return;
 }
 const d=jobEstimate(job),data=d?{...s.data,...d.observed_state}:s.data||{},players=Array.isArray(data.players)?data.players:[],archived=(job?.purpose||s.purpose)==='ARCHIVED_SNAPSHOT_ESTIMATE';
 const sourceTime=d?.source_updated_at||s.source_updated_at,time=d?.game_time_s??s.game_time_s;
 $('#detail-source').textContent=modeName(s);
 const html=`<div class="detail-heading"><h2>Матч #${esc(s.source_match_id||'—')}</h2>${badge(archived?(completed(s)?'Завершён':'Архивный снимок'):status(s).label,'neutral')}</div><div class="detail-top">${jobPanel()}<article class="scoreboard"><div class="score-main"><div class="team-radiant"><div class="team-label">Radiant</div></div><div><div class="big-score"><span>${integer(data.radiant_score)}</span><em>:</em><span>${integer(data.dire_score)}</span></div><div class="game-clock">${clock(time)}<span>На момент снимка</span></div></div><div class="team-dire"><div class="team-label">Dire</div></div></div><div class="score-meta"><span>${esc(estimateProvider(s,d))}</span><time>${date(sourceTime)}</time></div></article></div><div class="section-title"><h2>Герои</h2><span>Из снимка расчёта</span></div><div class="rosters">${roster(players,0,players.length===10)}${roster(players,1,players.length===10)}</div><details class="details" data-detail="job-origin"><summary>О расчёте</summary><p class="model-note">${archived?'Рассчитано после получения архивного снимка. Не текущий live-прогноз; завершение матча не предполагается.':'Текущая доступность проверяется по свежести источника и версии анализа.'}</p><pre>${esc(JSON.stringify({job_id:state.selectedJob,purpose:job?.purpose,model_release_id:job?.model_release_id,computed_at:d?.inferred_at||job?.completed_at,source_updated_at:sourceTime,current_forecast:d?.current_forecast,quality_claim_permitted:d?.quality_claim_permitted,reason:job?.reason},null,2))}</pre></details>`;
 replacePreservingDetails($('#match-detail'),html);
 $('#match-detail').querySelectorAll('img').forEach(img=>img.addEventListener('error',()=>img.remove(),{once:true}));
 replacePreservingDetails($('#history-detail'),`<div class="history-match-label"><strong>Матч #${esc(s.source_match_id||'—')}</strong></div>${d?`<section class="chart-panel"><h3>Один сохранённый снимок</h3><p>${clock(d.game_time_s)} · Счёт ${integer(d.observed_state.radiant_score)} : ${integer(d.observed_state.dire_score)}</p><p>Radiant ${pct(d.probability_radiant)} · Dire ${pct(1-d.probability_radiant)}</p><p class="model-note">${date(d.source_updated_at)}</p></section>`:jobPanel()}`);
}
let jobPollTimer=null,jobPollFailures=0;
function stopJobPoll(){if(jobPollTimer!==null)clearTimeout(jobPollTimer);jobPollTimer=null;jobPollFailures=0;}
function scheduleJobPoll(id,epoch,detailEpoch){
 if(jobPollTimer!==null)clearTimeout(jobPollTimer);jobPollTimer=null;
 if(state.selectedJob!==id||state.epoch!==epoch||state.detailEpoch!==detailEpoch||state.mode!=='LIVE_POLL')return;
 if(typeof state.jobError==='string'||(!state.jobError&&!jobPending(state.job?.status)))return;
 const delay=state.jobError?Math.min(30000,1000*2**Math.min(jobPollFailures,5)):1000;
 jobPollTimer=setTimeout(()=>{jobPollTimer=null;if(state.selectedJob===id&&state.epoch===epoch&&state.detailEpoch===detailEpoch&&state.mode==='LIVE_POLL')void requestJob(id);},delay);
}
async function requestJob(id,create=false){
 if(!validUUID(id)||state.mode!=='LIVE_POLL')return;
 const epoch=state.epoch,detailEpoch=state.detailEpoch;
 const selected=()=>state.selectedJob===id&&state.epoch===epoch&&state.detailEpoch===detailEpoch&&state.mode==='LIVE_POLL';
 if(!jobRequests.has(id)){
  const task=(async()=>{let response;try{response=await api(create?`/v1/on-demand/candidates/${id}/jobs`:`/v1/on-demand/jobs/${id}`,create?{method:'POST',headers:{'Idempotency-Key':id}}:{});}catch(error){if(!create||[404,409,429].includes(error.status))throw error;response=await api(`/v1/on-demand/jobs/${id}`);}if(!validJob(response,id))throw new Error('Invalid job');response._verified=true;jobCache.set(id,response);return response;})();
  jobRequests.set(id,task);task.finally(()=>{if(jobRequests.get(id)===task)jobRequests.delete(id);}).catch(()=>{});
 }
 try{const response=await jobRequests.get(id);if(!selected())return;state.job=response;state.jobError=false;jobPollFailures=0;state.session={...response.snapshot,purpose:response.purpose};
  if(response.purpose==='CURRENT'&&validUUID(response.analysis_session_id)&&jobEstimate(response)){
   connection(true);
   const follow=selectSession(response.analysis_session_id,false);writeRoute(false);await follow;return;
  }
  renderList();renderJobDetail();}
 catch(error){const cached=jobCache.get(id);if(cached?.purpose==='CURRENT')jobCache.set(id,{...cached,forecast_availability:null,_verified:false});if(selected()){state.job=jobCache.get(id)||state.job;state.jobError=[404,409].includes(error.status)?'job_unavailable':['live_tracking_capacity','prediction_queue_full'].includes(error.code)?error.code:true;jobPollFailures++;renderList();renderJobDetail();}}
 finally{if(selected())scheduleJobPoll(id,epoch,detailEpoch);}
}
async function selectJob(id,explicit=false,candidate=null){
 if(!validUUID(id)||state.mode!=='LIVE_POLL')return;
 const already=state.selectedJob===id;
 if(!already){stopJobPoll();state.detailEpoch++;state.selectedJob=id;state.selected=null;state.selectedCatalog=null;state.history=[];state.retrospective=null;state.retrospectiveKey=null;state.job=jobCache.get(id)||null;state.session=state.job?{...state.job.snapshot,purpose:state.job.purpose}:candidate;state.jobError=false;}
 state.detailOpen=true;state.restorePending=false;if(explicit)writeRoute(!already);renderDirectory();renderList();renderJobDetail();
 const create=explicit&&candidate&&!candidate.processing_state&&!jobCache.has(id);
 await requestJob(id,create);
}
function currentDecision() {return state.session?.current_decision || {};}
function modelBlock() {
 const s=state.session||{},d=currentDecision(),kind=d.model_kind||s.model_kind||'',a=availability(s);
 const available=d.prediction_status==='AVAILABLE'&&num(d.probability_radiant)&&d.probability_radiant>=0&&d.probability_radiant<=1&&a.available&&state.connected;
 let content='';
 if(available)content=`<div class="model-heading"><h2>Вероятность победы</h2>${badge('Экспериментальная','warn')}</div><div class="probability-row"><div class="probability-number">${pct(d.probability_radiant)}<small>Radiant</small></div><div class="probability-dire">${pct(1-d.probability_radiant)} <small>Dire</small></div></div><div class="probability-bar" role="img" aria-label="Оценка Radiant ${pct(d.probability_radiant)}, Dire ${pct(1-d.probability_radiant)}"><div style="width:${d.probability_radiant*100}%"></div></div><p class="model-note">Данные для прогноза · ${esc(decisionProvenance(d))}</p>${d.out_of_training_cohort===true?'<p class="context-note amber" role="note">Вне обучающего режима: экспериментальная оценка</p>':''}`;
 else content=`<div class="model-heading"><h2>${a.status==='pending'?'Ожидает расчёта':'Вероятность недоступна'}</h2></div><p class="model-note">${!state.connected?'Нет связи. Актуальность оценки не подтверждена.':a.status==='pending'?'Новое наблюдение ещё обрабатывается.':s._catalogOnly?'Для этого снимка прогноз не записан.':completed(s)?'Наблюдение закрыто.':a.status==='stale'||a.status==='source_missing'?'Данные источника не обновляются.':'Этот снимок не подходит модели.'}</p>`;
 const why=a.reason||d.reason||s.eligibility_reason;
 if(!available&&why)content+=`<details class="details" data-detail="forecast-reason"><summary>Почему нет текущего прогноза</summary><p class="model-note">${esc(reason(why))}</p></details>`;
 if(kind==='live_score_logistic_v1')content+='<details class="details" data-detail="score-method"><summary>О модели</summary><p class="model-note">Оценка зависит от счёта. Модель экспериментальная, обучена на небольшой выборке. Обучена на рейтинговых играх All Pick. Доступность других лобби определяется закреплённой политикой модели. Диапазон: 0–40 минут. Качество на будущих матчах ещё не подтверждено.</p></details>';
 return `<section class="model-panel ${available?'':'quiet'}">${content}</section>`;
}

const retrospectiveReasons={known_training_outcome:'Матч входил в обучение этой модели. Отдельная оценка для него не показывается.',no_eligible_archived_inputs:'Нет архивных снимков, пригодных для отдельного расчёта.',completed_real_session_required:'Нужен завершённый реальный матч с записанной историей.',active_state_model_required:'Активная модель по счёту недоступна.',archived_provenance_mismatch:'Происхождение архивного снимка не подтверждено.',archived_payload_hash_mismatch:'Контрольная сумма архивного снимка не совпадает.',archived_timestamp_mismatch:'Время архивного снимка не прошло проверку.',archived_semantic_hash_mismatch:'Состояние архивного снимка не прошло проверку.',archived_patch_conflict:'Версия игры в архивном снимке не подтверждена.',invalid_archived_input:'Архивный снимок не прошёл проверку.',training_member:'Матч входил в обучение этой модели. Ретроспективная оценка для него не показывается.',protected_window:'Матч относится к защищённому временному окну. Ретроспективный расчёт исключён.',unsupported_clock_phase:'Архивные снимки вне поддерживаемых 0–40 минут.',session_not_closed:'Ретроспективная оценка доступна только для закрытого наблюдения.'};
function savedStatePanel(part='all'){
 const s=state.session,d=savedState(s);if(!d)return '';
 const primary=`<div class="model-heading"><h2>Вероятность победы</h2>${badge('Экспериментальная модель','warn')}</div><div class="retrospective-estimate"><div>${pct(d.probability_radiant)}<small>Radiant</small></div><div class="archive-dire">${pct(1-d.probability_radiant)}<small>Dire</small></div></div><p class="context-note">${s.source_mode==='SYNTHETIC_DEMO'?'Снимок сценария на '+clock(d.game_time_s):'Прогноз на '+clock(d.game_time_s)+', записан во время игры'}</p><p class="model-note">${esc(decisionProvenance(d))}</p>${d.out_of_training_cohort===true?'<p class="context-note amber">Вне обучающего режима: экспериментальная оценка</p>':''}`;
 const history=`${chartPanel()}<details class="details" data-detail="saved-state-origin"><summary>О расчёте</summary><p class="model-note">Источник: ${date(d.source_updated_at)}. Рассчитано: ${date(d.inferred_at)}. Модель: ${esc(d.model_release_id)}. Это сохранённый прогноз, не текущая вероятность.</p></details>`;
 return `<section class="saved-state-panel">${part!=='history'?primary:''}${part!=='primary'?history:''}</section>`;
}
function completedPanel(part='all'){
 if(savedState(state.session))return savedStatePanel(part);
 if(state.session?.source_mode==='SYNTHETIC_DEMO'){
  const history=chartPanel();
  const note='<p class="model-note">Для этого сценария нет сохранённого прогноза по счёту.</p>';
  return part==='history'?history:history?(part==='primary'?'':history):note;
 }
 return retrospectivePanel(part);
}
function retrospectiveData(){
 const s=state.session,r=state.retrospective,d=r?.data;
 return s?.source_mode==='LIVE_POLL'&&completed(s)&&r?.status==='ready'&&d?.status==='AVAILABLE'&&d.analysis_session_id===s.analysis_session_id&&d.retrospective_model?.release_id===state.system?.active_model?.release_id&&d.forecast_origin==='POST_HOC_ARCHIVED_INPUT'&&d.current_forecast===false&&d.quality_claim_permitted===false?d:null;
}
function retrospectivePanel(part='all'){
 const s=state.session;
 if(!s||s.source_mode!=='LIVE_POLL'||!completed(s)||!s.analysis_session_id)return '';
 const heading='<div class="model-heading"><h2>Вероятность победы</h2><span class="badge warn">Экспериментальная модель</span></div>';
 const note='<p class="context-note">Расчёт по снимкам завершённого матча</p>';
 const r=state.retrospective;
 if(!state.system?.active_model?.release_id)return `<section class="retrospective-panel">${heading}<p class="model-note">Активная модель пока не подтверждена.</p></section>`;
 if(part==='history'&&(!r||r.status!=='ready'))return '';
 if(!r||r.status==='loading')return `<section class="retrospective-panel">${heading}<p class="model-note">Проверяем архивные снимки…</p></section>`;
 if(r.status==='error')return `<section class="retrospective-panel">${heading}<p class="model-note">Не удалось получить отдельный расчёт. Записанная история матча не изменена.</p><button class="text-button" data-retry-retrospective>Повторить проверку</button></section>`;
 const d=r.data;
 if(d.analysis_session_id!==s.analysis_session_id||d.retrospective_model?.release_id!==state.system?.active_model?.release_id)return '';
 const last=d.status==='AVAILABLE'&&availableEstimate(d.latest_available)?d.latest_available:null;
 const result=last?`<div class="retrospective-estimate"><div>${pct(last.probability_radiant)}<small>Radiant</small></div><div class="archive-dire">${pct(1-last.probability_radiant)}<small>Dire</small></div></div>`:`<p class="model-note">${esc(retrospectiveReasons[d.reason]||reason(d.reason))}</p>${Object.keys(d.exclusion_counts||{}).slice(0,5).map(code=>`<p class="model-note">${esc(retrospectiveReasons[code]||reason(code))}</p>`).join('')}`;
 const primary=`${heading}${note}${last?.out_of_training_cohort===true?'<p class="context-note amber">Вне обучающего режима: экспериментальная оценка</p>':''}${result}`;
 const history=`${last?predictionChart(d.items,'post_hoc'):''}${d.truncated?`<p class="model-note">Показано последнее окно снимков. Более ранних наблюдений не показано: ${integer(d.omitted_earlier_observations)}.</p>`:''}<details class="details" data-detail="retrospective-table"><summary>Снимки и время отдельного расчёта</summary><p class="model-note">Рассчитано: ${date(d.computed_at)}. Модель: ${esc(d.retrospective_model.release_id)}.</p><div class="table-wrap"><table><thead><tr><th>№</th><th>Время игры</th><th>Radiant : Dire</th><th>Radiant</th><th>Время источника</th><th>Ограничение</th></tr></thead><tbody>${d.items.map(item=>`<tr><td>${esc(item.session_seq)}</td><td>${clock(item.game_time_s)}</td><td>${integer(item.observed_state?.radiant_score)} : ${integer(item.observed_state?.dire_score)}</td><td>${availableEstimate(item)?pct(item.probability_radiant):'—'}</td><td>${date(item.source_updated_at)}</td><td>${item.prediction_status==='AVAILABLE'?'—':esc(retrospectiveReasons[item.reason]||reason(item.reason))}</td></tr>`).join('')}</tbody></table></div></details><details class="details" data-detail="retrospective-provenance"><summary>О расчёте</summary><p class="model-note">Рассчитано сейчас; не прогноз, записанный во время игры. Экспериментальная модель, качество на будущих матчах не подтверждено.</p><pre>${esc(JSON.stringify({forecast_origin:d.forecast_origin,computed_at:d.computed_at,current_forecast:d.current_forecast,quality_claim_permitted:d.quality_claim_permitted,retrospective_model:d.retrospective_model,original_binding:d.original_binding,inputs:d.items.map(item=>({session_seq:item.session_seq,input_event_id:item.input_event_id,original_payload_hash:item.original_payload_hash,source_receipt_sha:item.source_receipt_sha,source_semantic_hash:item.source_semantic_hash,patch_resolution:item.patch_resolution,training_membership:item.training_membership,provenance_mode:item.provenance_mode}))},null,2))}</pre></details>`;
 return `<section class="retrospective-panel ${part==='history'?'archive-history':''}">${part!=='history'?primary:''}${part!=='primary'?history:''}</section>`;
}
async function fetchRetrospective(s){
 const release=state.system?.active_model?.release_id;
 if(!s||s.source_mode!=='LIVE_POLL'||!completed(s)||!s.analysis_session_id||!release||savedState(s))return;
 const id=s.analysis_session_id,key=id+':'+release,epoch=state.detailEpoch,modeEpoch=state.epoch;
 if(state.retrospectiveKey===key)return;
 state.retrospectiveKey=key;state.retrospective={status:'loading'};renderDetail();
 const stillSelected=()=>state.selected===id&&state.detailEpoch===epoch&&state.epoch===modeEpoch&&state.retrospectiveKey===key&&state.system?.active_model?.release_id===release;
 try{
  const data=await api(`/v1/analysis-sessions/${encodeURIComponent(id)}/retrospective`);
  if(!stillSelected())return;
  if(data?.analysis_session_id!==id||data.forecast_origin!=='POST_HOC_ARCHIVED_INPUT'||data.current_forecast!==false||data.quality_claim_permitted!==false||data.retrospective_model?.release_id!==release||!['AVAILABLE','UNAVAILABLE'].includes(data.status)||![data.available_count,data.unavailable_count,data.total_observations].every(v=>Number.isInteger(v)&&v>=0)||!Array.isArray(data.items)||!Number.isFinite(Date.parse(data.computed_at))||data.items.some(item=>!['AVAILABLE','UNAVAILABLE'].includes(item.prediction_status)||(item.prediction_status==='AVAILABLE'&&!availableEstimate(item))))throw new Error('Invalid retrospective response');
  state.retrospective={status:'ready',data};renderDetail();
 }catch{if(stillSelected()){state.retrospective={status:'error'};renderDetail();}}
}

function predictionChart(items,origin='saved') {
 const points=[],segments=[];
 let previous=null;
 for(const item of items){
  const valid=origin==='post_hoc'?availableEstimate(item):savedDecision(item);
  if(!valid||!num(item.game_time_s)){previous=null;continue;}
  const time=item.game_time_s;
  if(!previous||time<=previous.time||time-previous.time>120||
     (num(item.session_seq)&&num(previous.seq)&&item.session_seq!==previous.seq+1))segments.push([]);
  const point={time,seq:item.session_seq,p:item.probability_radiant,score:item.observed_state,index:points.length,provenance:decisionProvenance(item)};
  points.push(point);segments[segments.length-1].push(point);previous=point;
 }
 if(!points.length)return '<p class="chart-empty">Нет оценок с известным игровым временем.</p>';
 const latest=points[points.length-1];
 const score=point=>Number.isInteger(point.score?.radiant_score)&&Number.isInteger(point.score?.dire_score)
  ?point.score.radiant_score+' : '+point.score.dire_score:'—';
 const description=point=>`Снимок ${point.index+1} из ${points.length}, ${clock(point.time)}, счёт ${score(point)}, Radiant ${pct(point.p)}, Dire ${pct(1-point.p)}, ${point.provenance}`;
 const slider=`<label class="chart-scrubber"><span>Снимок <b data-chart-position>${points.length} из ${points.length}</b></span><input type="range" min="0" max="${latest.index}" step="1" value="${latest.index}" data-chart-slider aria-label="Снимок прогноза" aria-valuetext="${esc(description(latest))}"></label>`;
 const readout=`<div class="chart-readout"><span>Время игры <b data-chart-time>${clock(latest.time)}</b></span><span>Счёт <b data-chart-score>${score(latest)}</b></span><span class="chart-radiant">Radiant <b data-chart-radiant>${pct(latest.p)}</b></span><span class="chart-dire">Dire <b data-chart-dire>${pct(1-latest.p)}</b></span><span class="chart-source">Источник снимка <b data-chart-provenance>${esc(latest.provenance)}</b></span></div>`;
 const key=esc(state.session?.analysis_session_id||'')+'-'+origin;
 const header=`<div class="prediction-history" data-chart-key="${key}"><div class="chart-heading"><h3>Вероятность победы Radiant</h3>${points.length===1?'<span>Один снимок</span>':`<span class="chart-selected" data-chart-selected>${clock(latest.time)} · ${pct(latest.p)}</span>`}</div>`;
 if(points.length===1)return header+readout+'</div>';
 const times=points.map(point=>point.time),start=Math.min(...times),end=Math.max(...times);
 const mobile=window.matchMedia('(max-width:640px)').matches,W=mobile?360:960,H=mobile?180:206,L=mobile?40:48,R=mobile?20:28,T=12,B=32;
 const x=time=>start===end?(L+W-R)/2:L+(time-start)/(end-start)*(W-L-R),y=p=>T+(1-p)*(H-T-B);
 const title=origin==='post_hoc'?'Оценки по архивным снимкам, рассчитанные сейчас':'Сохранённые оценки Radiant';
 let svg=`<svg class="chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="${title}"><title>${title}</title>`;
 for(const p of (mobile?[1,0.5,0]:[1,0.75,0.5,0.25,0])){
  svg+=`<line class="chart-grid${p===0.5?' chart-even':''}" x1="${L}" x2="${W-R}" y1="${y(p)}" y2="${y(p)}"/><text x="${L-7}" y="${y(p)+4}" text-anchor="end">${p*100}%</text>`;
 }
 const spacing=(end-start)/(mobile?3:6),step=[1,5,10,15,30,60,120,300,600,900,1800].find(s=>s>=spacing)||Math.ceil(spacing/600)*600;
 for(let time=start===end?start:Math.ceil(start/step)*step;time<=end;time+=step)svg+=`<text x="${x(time)}" y="${H-7}" text-anchor="middle">${clock(time)}</text>`;
 let lastPoint=null;
 for(const segment of segments){
  const first=segment[0];
  if(lastPoint)svg+=`<line class="chart-gap" x1="${x(lastPoint.time)}" x2="${x(first.time)}" y1="${y(lastPoint.p)}" y2="${y(first.p)}"/>`;
  lastPoint=segment[segment.length-1];
  if(segment.length>1)svg+=`<polyline points="${segment.map(p=>x(p.time)+','+y(p.p)).join(' ')}" fill="none" stroke="#a7dfca" stroke-width="2" stroke-linejoin="round"/>`;
 }
 svg+=`<line class="chart-cursor" x1="${x(latest.time)}" x2="${x(latest.time)}" y1="${T}" y2="${H-B}"/>`;
 for(const p of points)svg+=`<circle class="chart-point${p===latest?' selected':''}" data-chart-index="${p.index}" data-snapshot="${esc(p.seq??p.index)}" data-time="${clock(p.time)}" data-score="${score(p)}" data-radiant="${pct(p.p)}" data-dire="${pct(1-p.p)}" data-provenance="${esc(p.provenance)}" data-description="${esc(description(p))}" cx="${x(p.time)}" cy="${y(p.p)}" r="3"><title>${clock(p.time)} · Radiant ${pct(p.p)} · Dire ${pct(1-p.p)}</title></circle>`;
 const gap=segments.length>1?'<p class="chart-note">Пунктир соединяет точки при пропуске снимка, паузе дольше двух минут или сбое игровых часов.</p>':'';
 return header+svg+'</svg>'+slider+readout+gap+'</div>';
}
function applyChartSelection(slider){
 const root=slider.closest('.prediction-history');
 const point=root.querySelector('[data-chart-index="'+slider.value+'"]');
 if(!point)return;
 for(const field of ['time','score','radiant','dire','provenance'])root.querySelector('[data-chart-'+field+']').textContent=point.dataset[field];
 root.querySelector('[data-chart-selected]').textContent=point.dataset.time+' · '+point.dataset.radiant;
 root.querySelector('[data-chart-position]').textContent=(Number(slider.value)+1)+' из '+(Number(slider.max)+1);
 slider.setAttribute('aria-valuetext',point.dataset.description);
 root.querySelector('.chart-point.selected')?.classList.remove('selected');point.classList.add('selected');
 const guide=root.querySelector('.chart-cursor'),cx=point.getAttribute('cx');
 guide.setAttribute('x1',cx);guide.setAttribute('x2',cx);
}
document.addEventListener('input',event=>{
 if(event.target.matches('[data-chart-slider]'))applyChartSelection(event.target);
});
function pickChartPoint(event,svg){
 const slider=svg.closest('.prediction-history').querySelector('[data-chart-slider]');
 if(!slider)return;
 const cursor=new DOMPoint(event.clientX,event.clientY).matrixTransform(svg.getScreenCTM().inverse());
 let best,distance=Infinity;
 for(const point of svg.querySelectorAll('.chart-point')){
  const dx=Math.abs(cursor.x-point.cx.baseVal.value),dy=Math.abs(cursor.y-point.cy.baseVal.value);
  const delta=Math.hypot(dx,dy);
  if(delta<distance){distance=delta;best=point;}
 }
 if(best){slider.value=best.dataset.chartIndex;applyChartSelection(slider);}
}
function chartPanel() {
 if(!state.history.some(savedDecision))return '';
 return `<section class="chart-panel">${predictionChart(state.history)}</section>`;
}
const renderedMarkup=new WeakMap();
function replacePreservingDetails(el,html) {
 const previous=renderedMarkup.get(el);
 if(previous?.html===html&&previous.firstChild===el.firstChild)return;
 const open=[...el.querySelectorAll('details[open]')].map(d=>d.dataset.detail);
 const active=el.contains(document.activeElement)?document.activeElement:null;
 const focusedDetail=active?.tagName==='SUMMARY'?active.parentElement?.dataset.detail:null;
 const focusedAction=active?.hasAttribute('data-open-history')?'data-open-history':active?.hasAttribute('data-more-history')?'data-more-history':null;
 const oldSlider=el.querySelector('[data-chart-slider]'),oldChart=oldSlider?.closest('.prediction-history');
 const pinned=oldSlider&&oldSlider.value!==oldSlider.max?oldChart.querySelector('.chart-point.selected')?.dataset.snapshot:null;
 el.innerHTML=html;renderedMarkup.set(el,{html,firstChild:el.firstChild});el.querySelectorAll('details').forEach(d=>{d.open=open.includes(d.dataset.detail);if(d.dataset.detail===focusedDetail)d.querySelector('summary')?.focus({preventScroll:true});});
 if(oldSlider){
  const slider=el.querySelector('[data-chart-slider]'),chart=slider?.closest('.prediction-history');
  if(slider&&chart.dataset.chartKey===oldChart.dataset.chartKey){
   if(pinned!=null){
    const point=[...chart.querySelectorAll('.chart-point')].find(p=>p.dataset.snapshot===pinned);
    if(point){slider.value=point.dataset.chartIndex;applyChartSelection(slider);}
   }
   if(active===oldSlider)slider.focus({preventScroll:true});
  }
 }
 if(focusedAction)el.querySelector('['+focusedAction+']')?.focus({preventScroll:true});
}
function renderDetail() {
 scheduleFreshnessExpiry();
 if(state.selectedJob){renderJobDetail();return;}
 const s=state.session;
 if(!s){if(state.selected)$('#match-detail').innerHTML='<div class="loading-state">Загрузка матча…</div>';renderHistory();return;}
 if(!viewable(s)){$('#detail-source').textContent='';$('#match-detail').innerHTML=excludedView();renderHistory();return;}
 const archived=savedState(s)||retrospectiveData()?.latest_available;
 const data=completed(s)&&availableEstimate(archived)?{...s.data,...archived.observed_state}:s.data||{},snapshotClock=completed(s)&&availableEstimate(archived)?archived.game_time_s:s.game_time_s,snapshotTime=completed(s)&&availableEstimate(archived)?archived.source_updated_at:s.source_updated_at,st=status(s),players=Array.isArray(data.players)?data.players:[],full=standardRoster(s)&&players.length===10;
 const outcome=s.outcome_status==='CONFIRMED'&&typeof s.radiant_win==='boolean';
 $('#detail-source').textContent=s.source_mode==='SYNTHETIC_DEMO'?'Синтетическое демо':modeName(s);
 const html=`<div class="detail-heading"><h2>${s.source_mode==='SYNTHETIC_DEMO'?'Демо '+esc(String(s.analysis_session_id||'').slice(0,8)):'Матч #'+esc(s.source_match_id||'без номера')}</h2>${badge(st.label,st.tone)}</div><div class="detail-top">${completed(s)?completedPanel('primary'):modelBlock()}<article class="scoreboard"><div class="score-main"><div class="team-radiant"><div class="team-label">Radiant</div></div><div><div class="big-score"><span>${integer(data.radiant_score)}</span><em>:</em><span>${integer(data.dire_score)}</span></div><div class="game-clock">${clock(snapshotClock)}<span>На момент снимка</span></div></div><div class="team-dire"><div class="team-label">Dire</div></div></div>${outcome?`<div class="winner-banner" data-winner="${s.radiant_win?'radiant':'dire'}">Итог матча: победа ${s.radiant_win?'Radiant':'Dire'}</div>`:''}<div class="score-meta"><span>${s.source_mode==='SYNTHETIC_DEMO'?'Синтетический снимок':esc(estimateProvider(s,completed(s)&&availableEstimate(archived)?archived:null))}</span><time title="${esc(date(snapshotTime))}">${esc(date(snapshotTime))}</time></div></article></div>${!state.connected&&$('#api-alert').hidden?'<p class="context-note amber">Нет связи с сервером. Показаны последние загруженные данные.</p>':''}${completed(s)?completedPanel('history'):''}${(s._catalogOnly||!state.history.length)&&!retrospectiveData()&&!savedState(s)?'<div class="untracked-history"><strong>Записанной истории нет</strong><span>Доступен последний снимок счёта и героев.</span></div>':completed(s)?'':chartPanel()}<div class="section-title"><h2>Герои</h2><span>${completed(s)&&!archived?.observed_state?.players?'Состав последнего снимка':'Из снимка оценки'}</span></div><div class="rosters">${roster(players,0,full)}${roster(players,1,full)}</div><details class="details" data-detail="session"><summary>Данные снимка</summary><dl class="detail-grid"><dt>Источник</dt><dd>${esc(providerName(s))}</dd><dt>Время источника</dt><dd>${date(s.source_updated_at)}</dd><dt>Получено</dt><dd>${date(s.received_at)}</dd><dt>Режим / лобби</dt><dd>${esc(data.game_mode??'—')} / ${esc(data.lobby_type??'—')}</dd><dt>Модель сессии</dt><dd>${esc(s.model_release_id||'не назначена')}</dd><dt>Ограничение</dt><dd>${esc(reason(availability(s).reason||currentDecision().reason||s.eligibility_reason))}</dd></dl>${!outcome&&!completed(s)&&s.source_mode==='LIVE_POLL'?'<p class="model-note">Исход не подтверждён. Исчезновение из каталога само по себе не означает завершение игры.</p>':''}</details>${s._catalogOnly?'':'<button class="text-button" data-open-history>Открыть историю снимков</button>'}`;
 replacePreservingDetails($('#match-detail'),html);
 $('#match-detail').querySelectorAll('img').forEach(img=>img.addEventListener('error',()=>img.remove(),{once:true}));
 renderHistory();
}

function renderHistory() {
 if(state.selectedJob){renderJobDetail();return;}
 const s=state.session;
 if(!s){
  const imported=matchLookup?.data?.imported_match;
  const html=imported&&isSelectedLookup(matchLookup)?importedCard(imported,matchLookup,true):
   matchLookup?.status==='loading'&&isSelectedLookup(matchLookup)?'<p class="model-note">Загружаем матч…</p>':
   '<div class="empty-state"><h2>Матч не выбран</h2></div>';
  replacePreservingDetails($('#history-detail'),html);return;
 }
 const items=state.history.filter(d=>d.model_kind==='live_score_logistic_v1');
 const body=completed(s)?completedPanel():chartPanel();
 const html=`<div class="history-match-label"><strong>${s.source_mode==='SYNTHETIC_DEMO'?'Демо '+esc(String(s.analysis_session_id).slice(0,8)):'Матч #'+esc(s.source_match_id||'—')}</strong></div>${body||'<p class="model-note">Записанной истории вероятности нет.</p>'}${!completed(s)&&state.historyMore?'<button class="text-button" data-more-history>Ещё снимки</button>':''}${items.length?`<details class="details" data-detail="state-history"><summary>Сохранённые оценки по счёту</summary><div class="table-wrap"><table><thead><tr><th>Время игры</th><th>Radiant</th><th>Время расчёта</th></tr></thead><tbody>${items.map(d=>`<tr><td>${clock(d.game_time_s)}</td><td>${savedDecision(d)?pct(d.probability_radiant):'—'}</td><td>${date(d.inferred_at)}</td></tr>`).join('')}</tbody></table></div></details>`:''}`;
 replacePreservingDetails($('#history-detail'),html);
}
function renderSystem() {
 const sys=state.system;
 if(!sys){
  $('#system-detail').textContent=state.systemFailed?'Состояние сервисов временно недоступно.':'Загрузка состояния системы…';
  return;
 }
 const model=sys.active_model||{},kind=model.model_kind||'',experimental=model.serving_gate?.status==='EXPERIMENTAL',prior=/prior|baseline/i.test(kind);
 const activity=sys.forecast_activity?.by_source_mode||[],activityRows=['LIVE_POLL','SYNTHETIC_DEMO'].map(mode=>{const row=activity.find(r=>r.source_mode===mode);return `<div class="worker-row"><span>${mode==='LIVE_POLL'?'Реальные матчи':'Синтетическое демо'}</span><span>${row?'Оценок: '+integer(row.available_decisions)+' · '+(mode==='LIVE_POLL'?'Матчей: '+integer(row.matches):'Сценариев: '+integer(row.sessions)):'Нет данных'}</span><span class="worker-time">${row?.last_created_at?date(row.last_created_at):'Ещё нет сохранённых оценок'}</span></div>`;}).join('');
 const roles={on_demand:'Расчёты по запросу',collector:'Сбор матчей OpenDota',steam_collector:'Сбор матчей Steam',league_collector:'Матчи лиг DotaTV',ranked_collector:'Наблюдаемые пабы DotaTV',relay:'Публикация событий',demo:'Демо-сценарии',outcome:'Подтверждение исходов',inference:'Обработка модели'};
 replacePreservingDetails($('#system-detail'),`<div class="system-overview"><article class="system-model"><p>Активная модель</p><h2>${prior?'Базовая частота исходов':kind==='live_score_logistic_v1'?'Модель по текущему счёту':kind?'Модель по драфту':'Модель не определена'}</h2>${badge(experimental?'EXPERIMENTAL':prior?'BASELINE':'СТАТУС В ДЕТАЛЯХ',experimental?'warn':'neutral')}<p>${kind==='live_score_logistic_v1'?(model.recipe_id==='match_balanced_symmetric_clock_l2_v2'?'Оценка учитывает счёт и минуту игры. При равном счёте обе стороны получают 50%. Модель применяется до 40-й минуты.':'Оценка зависит от счёта. Модель применяется до 40-й минуты. Драфт и мета в расчёт не входят. Качество на будущих матчах пока не подтверждено.'):prior?'Частота побед Radiant в обучающей выборке. Не оценивает силу драфта.':kind?'Оценка состава героев. Счёт, золото и события не меняют прогноз. Проверка на будущих матчах не завершена.':'Активная модель не подтверждена. Нельзя определить её назначение или статус проверки.'}</p><p>Новые подходящие сессии получают активную модель. Существующие сохраняют закреплённую версию.</p></article><div class="system-numbers">${trackingCount()?`<div class="system-number"><span>Матчей под наблюдением</span><strong>${trackingCount()}</strong></div>`:''}<div class="system-number"><span>Обучающих матчей</span><strong>${integer(model.support?.matches)}</strong></div><div class="system-number"><span>Событий в outbox</span><strong>${integer(sys.pending_outbox)}</strong></div><div class="system-number"><span>Записей на проверке</span><strong>${integer(sys.quarantined)}</strong></div></div></div><div class="section-title"><h2>Сохранённые прогнозы по счёту</h2><span>Последняя запись · UTC</span></div><div class="workers">${activityRows}</div><div class="section-title"><h2>Сервисы</h2><span>Последний heartbeat</span></div><div class="workers">${(sys.heartbeats||[]).map(h=>{const seconds=h.updated_at?(Date.now()-Date.parse(h.updated_at))/1000:null;const good=h.status==='ok'&&num(seconds)&&seconds<180;return `<div class="worker-row"><span class="worker-role">${esc(roles[h.role]||h.role)}</span><span>${badge(h.status==='disabled'?'Отключён':good?'Heartbeat получен':'Требует внимания',good?'':h.status==='disabled'?'neutral':'warn')}</span><span class="worker-time">${date(h.updated_at)}</span></div>`;}).join('')||'<p class="system-note">Heartbeat отсутствуют. Состояние обработчиков неизвестно.</p>'}</div><p class="system-note">Heartbeat подтверждает работу процесса, но не гарантирует движение данных. Отключённый live-сборщик не переключает панель в демо. При недоступности API данные остаются последним известным снимком.</p><details class="details" data-detail="system-json"><summary>Покрытие источника и технические данные</summary><p>${esc(coverageNote())}</p><pre>${esc(JSON.stringify(sys,null,2))}</pre></details>`);
}
async function selectSession(id,explicit=false,catalogKey=null) {
 stopJobPoll();state.selectedJob=null;state.job=null;state.jobError=false;
 state.excludedCatalog=false;
 if(explicit){state.detailOpen=true;save('dp-open-view',JSON.stringify({mode:state.mode,session:id,catalog:catalogKey}));}
 const alreadySelected=id===state.selected;state.selectedCatalog=catalogKey;if(explicit){state.selected=id;writeRoute(true);}renderDirectory();
 if(alreadySelected&&state.session){if(explicit)$('#match-detail').focus({preventScroll:true});return;}
 state.selected=id;save('dp-selected-'+state.mode,id);state.session=null;state.retrospective=null;state.retrospectiveKey=null;state.history=[];state.historyCursor=0;state.historyMore=false;state.detailEpoch++;renderList();renderDetail();await fetchDetail(true);
 if(explicit&&state.selected===id){$('#match-detail').focus({preventScroll:true});window.scrollTo({top:0,behavior:'instant'});}
}
async function selectCatalog(key,explicit=true){
 stopJobPoll();state.selectedJob=null;state.job=null;state.jobError=false;
 const row=catalogRowByKey(key);if(!row)return;state.excludedCatalog=false;
 const offered=catalogProductRow(row);
 if(offered._candidate){await selectJob(offered.candidate_id,explicit,offered);return;}
 if(offered!==row&&offered.analysis_session_id){await selectSession(offered.analysis_session_id,explicit);return;}
 if(explicit){state.detailOpen=true;save('dp-open-view',JSON.stringify({mode:state.mode,catalog:key}));}
 if(row.analysis_session_id){await selectSession(row.analysis_session_id,explicit,key);return;}
 state.selected=null;state.selectedCatalog=key;if(explicit)writeRoute(true);state.detailEpoch++;state.detailBusy=false;state.retrospective=null;state.retrospectiveKey=null;state.session={...row,_catalogOnly:true,_seenAt:Date.now()};state.history=[];state.historyCursor=0;state.historyMore=false;renderDirectory();renderList();renderDetail();
 if(explicit){$('#match-detail').focus({preventScroll:true});window.scrollTo({top:0,behavior:'instant'});}
}

async function fetchDetail(reset=false) {
 if(!state.selected)return;
 const id=state.selected,epoch=state.detailEpoch,modeEpoch=state.epoch,requestedMode=state.mode;
 if(state.detailBusy&&!reset)return;
 state.detailBusy=true;
 try {
  const cursor=reset?0:state.historyCursor;
  const [session,page]=await Promise.all([api(`/v1/analysis-sessions/${encodeURIComponent(id)}`),api(`/v1/analysis-sessions/${encodeURIComponent(id)}/predictions?limit=100&after_sequence=${cursor}`)]);
  if(id!==state.selected||epoch!==state.detailEpoch||modeEpoch!==state.epoch)return;
  if(!session||session.source_mode!==requestedMode||!Array.isArray(page.items))throw new Error('Invalid response');
  session._seenAt=Date.now();const catalogRow=state.selectedCatalog?catalogRowByKey(state.selectedCatalog):null;state.session={...session,current_decision:page.current_decision??session.current_decision,last_available_prediction:page.last_available_prediction??session.last_available_prediction};
  // Detail owns lifecycle and model binding; another response may close but never reopen it.
  if(completed(page))state.session.status='COMPLETED';
  if(catalogRow?.present===false)state.session.present=false;
  if(completed(catalogRow)){state.session.forecast_closed_at=catalogRow.forecast_closed_at||session.forecast_closed_at||catalogRow.source_updated_at;state.session.outcome_status=catalogRow.outcome_status||session.outcome_status;state.session.status='COMPLETED';}
  if(catalogRow&&Date.parse(catalogRow.source_updated_at)>Date.parse(session.source_updated_at)&&catalogRow.semantic_hash!==session.semantic_hash&&!completed(state.session))state.session.forecast_availability={scope:'live_state',status:'pending',reason:'awaiting_prediction',available_current_forecast:false};
  const listIndex=state.sessions.findIndex(row=>row.analysis_session_id===id);if(listIndex>=0)state.sessions[listIndex]=session;renderList();
  const merged=new Map((reset?[]:state.history).map(d=>[d.session_seq,d]));page.items.forEach(d=>merged.set(d.session_seq,d));state.history=[...merged.values()].sort((a,b)=>a.session_seq-b.session_seq);
  state.historyCursor=Math.max(0,...state.history.map(d=>d.session_seq||0));state.historyMore=page.items.length===100;renderDetail();void fetchRetrospective(state.session);
 } catch(error) {if(id===state.selected&&epoch===state.detailEpoch&&modeEpoch===state.epoch){connection(false);renderList();setError('Не удалось получить выбранный матч. Актуальность данных не подтверждена. Повторите обновление; режим не меняется.');if(!state.session)$('#match-detail').innerHTML='<div class="empty-state"><h2>Матч пока недоступен</h2><p>Не удалось загрузить данные этой сессии. Обновите панель или выберите другую.</p></div>';else renderDetail();}}
 finally {if(epoch===state.detailEpoch)state.detailBusy=false;}
}
const optionalRequests=new Map();
function restoreCatalogRoute(){
 if(!state.restorePending)return;
 const route=readRoute();if(!route.catalog||route.job||route.session)return;
 if(catalogRowByKey(route.catalog)){
  state.restorePending=false;state.detailOpen=true;void selectCatalog(route.catalog,false);return;
 }
 if(matchLookup?.status==='loading'&&matchLookup.epoch===state.epoch)return;
 if(['catalog','allPickCatalog','forecastCatalog'].some(key=>state.optionalStatus?.[key]==='loading'))return;
 if(['catalog','allPickCatalog','forecastCatalog'].some(key=>state.optionalStatus?.[key]==='error')){$('#match-detail').innerHTML='<div class="empty-state"><h2>Не удалось загрузить каталог</h2><p>Повторите обновление, чтобы открыть этот матч.</p></div>';return;}
 state.restorePending=false;state.excludedCatalog=true;$('#match-detail').innerHTML=excludedView();$('#history-detail').innerHTML=excludedView();
}
function refreshOptional(){
 if(state.mode!=='LIVE_POLL')return;
 const epoch=state.epoch,mode=state.mode;
 const paths={catalog:'/v1/live/catalog?cohort=all&scope=all&limit=200',allPickCatalog:'/v1/live/catalog?cohort=all_pick&scope=all&limit=200',forecastCatalog:'/v1/live/catalog?cohort=all_pick&scope=live_state&limit=200',candidates:'/v1/on-demand/candidates'};
 state.optionalStatus=state.optionalStatus||{};
 // Mark every catalog loading before any promise resolves, so a deep link waits for all pages.
 for(const key of Object.keys(paths)){
  if(state.optionalStatus[key]!=='ready')state.optionalStatus[key]='loading';
 }
 for(const [key,path] of Object.entries(paths)){
  const requestKey=epoch+':'+key;if(optionalRequests.has(requestKey))continue;
  const current=()=>state.epoch===epoch&&state.mode===mode;
  const task=(async()=>{
   try{const page=await api(path);if(!current())return;if(!Array.isArray(page?.items))throw new Error('Invalid directory');
    state[key]=key==='candidates'?page.items:{...page,items:page.items.map(r=>({...r,_seenAt:Date.now()}))};state.optionalStatus[key]='ready';
   }catch{if(!current())return;state[key]=key==='candidates'?[]:null;state.optionalStatus[key]='error';}
   if(!current())return;
   if(key==='forecastCatalog'){
    state.systemCoverage=state.forecastCatalog?.coverage||null;
    if(state.tab==='system')renderSystem();
   }
   renderList();restoreCatalogRoute();
  })();optionalRequests.set(requestKey,task);task.finally(()=>{if(optionalRequests.get(requestKey)===task)optionalRequests.delete(requestKey);}).catch(()=>{});
 }
}
function refreshSystemCoverage(){
 const epoch=state.epoch,key=epoch+':systemCoverage';
 const pending=optionalRequests.get(epoch+':forecastCatalog')||optionalRequests.get(key);
 if(pending)return pending;
 const task=api('/v1/live/coverage').catch(()=>null).then(coverage=>{
  if(epoch!==state.epoch||state.tab!=='system')return;
  state.systemCoverage=coverage;renderSystem();
 }).finally(()=>optionalRequests.delete(key));
 optionalRequests.set(key,task);return task;
}
$('#system-detail').addEventListener('click',event=>{
 const summary=event.target.closest('[data-detail="system-json"] > summary');
 if(summary&&!summary.parentElement.open)void refreshSystemCoverage();
});
function refreshSystem(epoch) {
 const key=epoch+':system';
 if(optionalRequests.has(key))return optionalRequests.get(key);
 const task=api('/v1/system').then(system=>{
  if(epoch!==state.epoch)return;
  state.system=system;state.systemFailed=false;renderSystem();
  if(state.tab==='system'){connection(true);setError('');$('#updated-at').textContent='· '+new Date().toLocaleTimeString('ru-RU',{timeZone:'UTC'});return;}
  renderList();
  if(state.connected)void fetchArchiveSummary();
 }).catch(()=>{
  if(epoch!==state.epoch)return;
  state.system=null;state.systemFailed=true;renderSystem();
  if(state.tab==='system'){connection(false);setError('Не удалось обновить состояние системы.');return;}
  renderList();
 }).finally(()=>optionalRequests.delete(key));
 optionalRequests.set(key,task);return task;
}
async function refresh() {
 if(state.tab==='system'&&!(state.restorePending&&state.detailOpen)){
  if($('#system-detail').querySelector('[data-detail="system-json"]')?.open)void refreshSystemCoverage();
  return refreshSystem(state.epoch);
 }
 if(state.busy)return;state.busy=true;const epoch=state.epoch,mode=state.mode;
 $('#refresh').disabled=true;
 try {
  refreshOptional();
  refreshSystem(epoch);
  const sessions=await api(`/v1/analysis-sessions?source_mode=${mode}&scope=all&limit=${state.sessionLimit}`);
  if(epoch!==state.epoch)return;
  if(!Array.isArray(sessions.items))throw new Error('Invalid response');
  state.sessions=sessions.items.map(s=>({...s,_seenAt:Date.now()}));
  state.next=sessions.next_cursor??null;state.coreFailed=false;state.lastSuccess=new Date();connection(true);setError('');$('#updated-at').textContent='· '+state.lastSuccess.toLocaleTimeString('ru-RU',{timeZone:'UTC'});
  if(state.pendingDemo){const found=state.sessions.find(s=>s.source_mode==='SYNTHETIC_DEMO'&&s.identity==='SYNTHETIC_DEMO:'+state.pendingDemo);if(found){state.pendingDemo=null;$('#demo-message').textContent='Синтетический сценарий создан. Его наблюдения открыты ниже.';state.selected=null;await selectSession(found.analysis_session_id,true);if(epoch!==state.epoch)return;}}
  renderList();renderSystem();void fetchArchiveSummary();
  if(state.restorePending){const route=readRoute();if(route.job&&mode==='LIVE_POLL'){state.restorePending=false;await selectJob(route.job,false);}else if(route.session){state.restorePending=false;state.detailOpen=true;await selectSession(route.session,false);}else if(route.catalog){restoreCatalogRoute();}else state.restorePending=false;if(epoch!==state.epoch)return;}

  if(state.selectedJob){renderJobDetail();}
  else if(state.selectedCatalog){const row=catalogRowByKey(state.selectedCatalog);if(row&&!state.selected){await selectCatalog(state.selectedCatalog,false);if(epoch!==state.epoch)return;}else if(state.selected){await fetchDetail();if(epoch!==state.epoch)return;}else if(state.session){state.session.eligibility_reason='MISSING';state.session.present=false;renderDetail();}}
  else if(state.selected){await fetchDetail();if(epoch!==state.epoch)return;}
  else renderHistory();
 } catch(error){if(epoch===state.epoch){state.coreFailed=true;connection(false);setError('Нет связи с сервером. Показаны последние загруженные данные.');renderList();if(state.session)renderDetail();}}
 finally {state.busy=false;$('#refresh').disabled=false;if(epoch!==state.epoch)refresh();}
}
async function changeMode(mode,push=true) {
 if(mode===state.mode)return;stopJobPoll();state.excludedCatalog=false;save('dp-open-view',null);state.restorePending=false;state.mode=mode;state.optionalStatus={};state.selectedJob=null;state.job=null;state.candidates=[];save('dp-mode',mode);state.epoch++;state.detailEpoch++;state.selected=null;state.selectedCatalog=null;state.detailOpen=false;state.session=null;state.retrospective=null;state.retrospectiveKey=null;state.sessions=[];state.catalog=null;state.allPickCatalog=null;state.forecastCatalog=null;state.directoryOpen=true;state.sessionLimit=100;state.history=[];state.historyCursor=0;state.historyMore=false;state.next=null;state.detailBusy=false;state.filter='available';state.assessment='all';state.archiveSummary=null;state.archiveSummaryKey=null;state.search='';$('#search').value='';$$('[data-filter]').forEach(b=>{b.classList.toggle('active',b.dataset.filter==='available');b.setAttribute('aria-pressed',String(b.dataset.filter==='available'));});renderModes();setTab(state.tab,false);if(push)writeRoute(true);renderList();renderDetail();$('#match-detail').innerHTML='<div class="loading-state">Загружаем выбранный источник…</div>';await refresh();
}
async function createDemo() {
 if(state.creating)return;state.creating=true;$('#create-demo').disabled=true;
 let key=state.demoKey;if(!key){key=globalThis.crypto?.randomUUID?.()||`demo-${Date.now()}-${Math.random().toString(36).slice(2)}`;state.demoKey=key;save('dp-demo-key',key);}
 const message=$('#demo-message');message.hidden=false;message.textContent='Создаём синтетический сценарий…';
 try {const result=await api('/v1/demos',{method:'POST',headers:{'Idempotency-Key':key}});if(!result?.id&&!result?.analysis_session_id)throw new Error('Unconfirmed');save('dp-demo-key',null);state.demoKey=null;state.pendingDemo=result.id;message.textContent='Синтетический сценарий принят. Первая сессия появится после обработки наблюдения.';if(result.analysis_session_id&&state.mode==='SYNTHETIC_DEMO'){message.textContent='Синтетический сценарий создан. Его наблюдения открыты ниже.';state.pendingDemo=null;await selectSession(result.analysis_session_id,true);}await refresh();}
 catch{message.textContent='Результат создания не подтверждён. Повторная попытка использует тот же ключ и не создаёт дубликат.';}
 finally{state.creating=false;$('#create-demo').disabled=false;}
}
async function moreSessions(){const epoch=state.epoch,cursor=state.next;if(cursor===null)return;$('#more-sessions').disabled=true;try{const page=await api(`/v1/analysis-sessions?source_mode=${state.mode}&scope=all&limit=100&after_index=${cursor}`);if(epoch!==state.epoch)return;const ids=new Set(state.sessions.map(s=>s.analysis_session_id));state.sessions.push(...page.items.filter(s=>!ids.has(s.analysis_session_id)).map(s=>({...s,_seenAt:Date.now()})));state.sessionLimit=Math.min(200,state.sessions.length);state.next=page.next_cursor??null;renderList();void fetchArchiveSummary();}catch{setError('Не удалось загрузить следующую страницу сессий. Повторите попытку.');}finally{$('#more-sessions').disabled=false;}}
$$('[data-tab]').forEach(b=>b.addEventListener('click',()=>b.dataset.tab==='matches'?showList():setTab(b.dataset.tab)));
$('.brand').addEventListener('click',event=>{event.preventDefault();showList();});
$('.skip-link').addEventListener('click',event=>{event.preventDefault();$('#workspace').focus();});
$$('[data-mode]').forEach(b=>b.addEventListener('click',()=>changeMode(b.dataset.mode)));
$$('[data-filter]').forEach(b=>b.addEventListener('click',()=>{state.filter=b.dataset.filter;writeRoute(false);$$('[data-filter]').forEach(x=>{x.classList.toggle('active',x===b);x.setAttribute('aria-pressed',String(x===b));});renderList();}));
$('#ranked-only').addEventListener('change',event=>{
 state.rankedOnly=event.target.checked;writeRoute(true);renderList();
});
$('#archive-assessment').addEventListener('click',()=>{if(!archiveSummaryMap())return;state.assessment=state.assessment==='available'?'all':'available';writeRoute(true);renderList();});
$('#back-to-list').addEventListener('click',()=>showList(true));
$('#match-search').addEventListener('submit', event => {event.preventDefault();submitMatchSearch();});
$('#search').addEventListener('paste', event => {
 pastedMatchId = parseMatchId(event.clipboardData?.getData('text') || '');
});
$('#search').addEventListener('input', event => {
 state.search = event.target.value;
 const id = searchedMatchId();
 if(state.mode==='LIVE_POLL'&&!state.detailOpen&&state.search.trim()&&
    (state.selected||state.selectedJob||state.selectedCatalog)&&String(state.session?.source_match_id)!==id){
  stopJobPoll();state.detailEpoch++;state.detailBusy=false;state.selected=null;state.selectedJob=null;
  state.selectedCatalog=null;state.job=null;state.jobError=false;state.session=null;state.history=[];
  state.historyCursor=0;state.historyMore=false;state.retrospective=null;state.retrospectiveKey=null;state.restorePending=false;
 }
 const completePaste = id && id === pastedMatchId && event.inputType === 'insertFromPaste';
 pastedMatchId = null;
 scheduleLookup(false, Boolean(completePaste));
 if (id?.length === 10 && !completePaste) {
  const request = matchLookup;
  const filter = state.filter;
  autoImportTimer = setTimeout(() => {
   if (isSelectedLookup(request) && request.importStatus == null && state.tab === 'matches' &&
       state.filter === filter && !state.detailOpen && !document.hidden) submitMatchSearch();
  }, 850);
 }
 writeRoute(false);
 renderList();
});
$('#session-list').addEventListener('click',e=>{
 if(e.target.closest('[data-import-match]')) {submitMatchSearch();return;}
 if(e.target.closest('[data-refresh-import]') && matchLookup?.data?.import_refresh_due) {
  void fetchImportedMatch(matchLookup);return;
 }
 if(e.target.closest('[data-retry-lookup]')){scheduleLookup(true);renderList();return;}const saved=e.target.closest('[data-lookup-job]');if(saved){void selectJob(saved.dataset.lookupJob,true);return;}const b=e.target.closest('[data-session]'),c=e.target.closest('[data-catalog]'),j=e.target.closest('[data-candidate]');if(j)selectJob(j.dataset.candidate,true,candidateRows().find(r=>r.candidate_id===j.dataset.candidate));else if(c)selectCatalog(c.dataset.catalog);else if(b)selectSession(b.dataset.session,true);});
$('#create-demo').addEventListener('click',createDemo);$('#refresh').addEventListener('click',()=>{if(searchedMatchId())scheduleLookup(true);state.listHTML=null;state.retrospectiveKey=null;state.archiveSummaryKey=null;refresh();loadHeroes(true);});$('#more-sessions').addEventListener('click',moreSessions);$('#history-select').addEventListener('click',()=>showList(true));
document.addEventListener('click',e=>{const graph=e.target.closest('svg.chart');if(graph){pickChartPoint(e,graph);return;}if(e.target.closest('[data-check-job]'))void requestJob(state.selectedJob);if(e.target.closest('[data-retry-job]'))void requestJob(state.selectedJob,true);if(e.target.closest('[data-show-all-archive]')){state.assessment='all';writeRoute(true);renderList();}if(e.target.closest('[data-retry-retrospective]')){state.retrospectiveKey=null;void fetchRetrospective(state.session);}if(e.target.closest('[data-open-archive]')){state.filter='archive';state.search='';$('#search').value='';showList();renderModes();renderList();}if(e.target.closest('[data-show-archive]')){state.filter='archive';writeRoute(false);renderModes();renderList();}if(e.target.closest('[data-back-matches]')){state.filter='available';state.assessment='all';state.search='';$('#search').value='';showList();renderModes();renderList();}if(e.target.closest('[data-open-history]'))setTab('history');if(e.target.closest('[data-more-history]'))fetchDetail();});
let resizeTimer;window.addEventListener('resize',()=>{clearTimeout(resizeTimer);resizeTimer=setTimeout(()=>{if(state.session)renderDetail();},200);});
function readRoute(){
 const [tab,query='']=location.hash.slice(1).split('?'),p=new URLSearchParams(query),mode=p.get('mode')||'LIVE_POLL';
 return {rankedOnly:p.get('ranked')==='1',tab:['matches','history','system'].includes(tab)?tab:'matches',mode:mode==='SYNTHETIC_DEMO'?mode:'LIVE_POLL',filter:['available','allpick','all','forecast','archive','completed'].includes(p.get('filter'))?p.get('filter'):'available',assessment:p.get('assessment')==='available'?'available':'all',search:p.get('q')||'',job:validUUID(p.get('job'))?p.get('job'):null,catalog:p.get('catalog'),session:/^[0-9a-f-]{36}$/i.test(p.get('session')||'')?p.get('session'):null};
}
let appliedHash='';
function writeRoute(push){
 const p=new URLSearchParams({mode:state.mode,filter:state.filter});if(state.rankedOnly&&state.filter==='forecast'&&state.mode==='LIVE_POLL')p.set('ranked','1');if(state.assessment==='available')p.set('assessment','available');if(state.search)p.set('q',state.search);
 if(state.detailOpen||state.tab==='history'){if(state.selectedJob)p.set('job',state.selectedJob);if(state.selectedCatalog)p.set('catalog',state.selectedCatalog);if(state.selected)p.set('session',state.selected);}
 const hash='#'+state.tab+'?'+p.toString();if(hash!==location.hash)history[push?'pushState':'replaceState']({dotapulse:true},'',hash);appliedHash=hash;
}
function applyRoute(){
 stopJobPoll();
 const r=readRoute(),params=new URLSearchParams(location.hash.split('?')[1]||'');if(params.get('filter')!==r.filter){params.set('filter',r.filter);history.replaceState({dotapulse:true},'','#'+r.tab+'?'+params.toString());}appliedHash=location.hash;state.epoch++;state.detailEpoch++;state.detailBusy=false;state.mode=r.mode;save('dp-mode',r.mode);state.filter=r.filter;state.rankedOnly=r.rankedOnly;state.assessment=r.assessment;state.archiveSummary=null;state.archiveSummaryKey=null;state.search=r.search;$('#search').value=r.search;
 state.optionalStatus={};state.selectedJob=null;state.job=null;state.jobError=false;state.candidates=[];state.selected=null;state.selectedCatalog=null;state.excludedCatalog=false;state.session=null;state.retrospective=null;state.retrospectiveKey=null;state.history=[];state.historyCursor=0;state.historyMore=false;state.sessions=[];state.catalog=null;state.allPickCatalog=null;state.forecastCatalog=null;state.next=null;state.sessionLimit=100;state.detailOpen=Boolean(r.job||r.catalog||r.session);state.restorePending=true;
 scheduleLookup(true);renderModes();setTab(r.tab,false);renderList();renderDetail();if(r.job&&r.mode==='LIVE_POLL')void selectJob(r.job,false);refresh();
}
function navigationChanged(){
 if(location.hash===appliedHash)return;
 const fromDetail=state.detailOpen,key=state.selectedJob||state.selectedCatalog||state.selected;
 applyRoute();
 if(fromDetail&&!state.detailOpen&&state.tab==='matches'){
  const row=[...$('#session-list').querySelectorAll('button')].find(b=>key&&
   [b.dataset.session,b.dataset.catalog,b.dataset.candidate,b.dataset.lookupJob].includes(key));
  (row||$('#search')).focus({preventScroll:true});
 }
}
document.addEventListener('visibilitychange',()=>{if(document.hidden)scheduleFreshnessExpiry();else refreshVisibleFreshness();});
window.addEventListener('popstate',navigationChanged);window.addEventListener('hashchange',navigationChanged);
let heroBusy=false,heroRetryAt=0,heroFailures=0;
async function loadHeroes(force=false){
 if(heroBusy||Object.keys(state.heroes).length||(!force&&Date.now()<heroRetryAt))return;heroBusy=true;
 try{const response=await fetch('/assets/heroes.json',{cache:'no-cache'});if(!response.ok)throw new Error('Hero manifest');const data=await response.json();if(!data||typeof data!=='object'||!Object.keys(data).length)throw new Error('Empty manifest');state.heroes=data;heroFailures=0;renderList();if(state.session)renderDetail();}
 catch{heroFailures++;heroRetryAt=Date.now()+Math.min(60000,5000*2**Math.min(heroFailures-1,4));}
 finally{heroBusy=false;}
}
history.replaceState({dotapulse:true},'',location.hash||'#matches?mode='+state.mode+'&filter=available');applyRoute();loadHeroes();
setInterval(()=>{if(!document.hidden){refresh();loadHeroes();}},5000);
})();
