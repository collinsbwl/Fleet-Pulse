// Live status comes from the feed. Analytics use a bounded window of saved
// samples, so opening the dashboard partway through a replay preserves context.
let report, reportError, pending, following = false;
let page = 'map';
const flagged = new Set();
const labels = {idle:'Idle',to_pickup:'To pickup',occupied:'Occupied'};
const rideLabel = v => v.status === 'stale' ? 'Stale' : labels[v.ride_state] || title(v.status);
const timeLabel = at => new Date(at).toISOString().slice(11,19);
const format = n => n.toLocaleString('en-US');
const pct = (x,n) => n ? (100*x/n).toFixed(1)+'%' : '—';
const shortID = id => id.slice(activeRun.length);

function resetReport() {
  pending?.abort();
  report = null;
  flagged.clear();
  reportError = '';
  $('badge').hidden = true;
  queueMicrotask(refresh);
}

function showPage(name) {
  page = name;
  for (const button of document.querySelectorAll('nav button')) {
    if (button.dataset.page === name) button.setAttribute('aria-current','page');
    else button.removeAttribute('aria-current');
  }
  $('mapView').hidden = name !== 'map';
  $('reports').hidden = name === 'map';
  $('reports').scrollTop = 0;
  if (name === 'map') {
    map?.resize();
    dirty = true;
    render();
  } else {
    $('pageTitle').textContent = name === 'overview' ? 'Fleet overview' : 'Diagnostics';
    drawReport();
    refresh();
  }
}
for (const button of document.querySelectorAll('nav button')) {
  button.onclick = () => showPage(button.dataset.page);
}
for (const id of ['ride','battery']) {
  $(id).onchange = () => {
    group = null;
    dirty = true;
    $('list').scrollTop = 0;
    render();
  };
}
$('follow').onclick = () => {
  following = !following;
  render();
};
$('refresh').onclick = () => refresh(true);

function inspectionOffset() {
  const panel = $('detail');
  return mobile.matches ? [0,-panel.offsetHeight/2] :
    [-Math.min(panel.offsetWidth/2,$('map').clientWidth/4),0];
}

function inspectCar(v) {
  const c = report?.cars[v.id];
  const incident = report?.incidents.find(i => i.id === v.id);
  $('shortID').textContent = shortID(v.id);
  $('rideName').textContent = (v.status === 'stale' ? 'Last state · ' : '') + (labels[v.ride_state] || 'Legacy vehicle');
  $('charge').textContent = v.battery_pct == null ? 'No battery data' : v.battery_pct.toFixed(2)+'%';
  $('chargeBar').hidden = v.battery_pct == null;
  $('chargeBar').value = v.battery_pct ?? 0;
  $('coordinates').textContent = v.lat.toFixed(5)+', '+v.lon.toFixed(5);
  $('diagnosis').classList.toggle('alert',!!incident);
  $('diagnosis').textContent = incident ? evidence(incident) :
    !c ? 'No recent diagnostic history' :
    c.longest_km < 1-1e-9 ? 'Battery drain · Insufficient data (1 km required)' :
    'Battery drain · '+(c.drain/c.km).toFixed(3)+' pp/km';
  $('follow').textContent = following ? 'Stop following' : 'Follow vehicle';
  $('follow').setAttribute('aria-pressed',String(following));
  const history = $('batteryHistory');
  if (history.car === c) return;
  history.car = c;
  history.replaceChildren();
  if (!c) return;
  const levels = c.battery.filter(n => n != null);
  const hi = Math.max(...levels), lo = Math.min(...levels);
  history.textContent = 'Recent trend · '+levels[0].toFixed(2)+'% → '+levels.at(-1).toFixed(2)+'%';
  const chart = document.createElementNS('http://www.w3.org/2000/svg','svg');
  chart.setAttribute('viewBox','0 0 240 42');
  chart.setAttribute('preserveAspectRatio','none');
  const path = document.createElementNS(chart.namespaceURI,'path');
  const points = c.battery.map((n,i) => {
    if (n == null) return '';
    const cmd = c.battery[i-1] == null ? 'M' : 'L';
    return cmd+(2+236*i/Math.max(1,c.battery.length-1))+' '+(5+32*(hi-n)/Math.max(.1,hi-lo));
  });
  path.setAttribute('d',points.join(' '));
  chart.append(path);
  history.append(chart);
}

function evidence(i) {
  return i.kind === 'gps' ? 'GPS unchanged for '+i.value+'s above 10 km/h' :
    'High drain · '+i.value.toFixed(3)+' pp/km';
}

async function readiness(signal) {
  try {
    const res = await fetch('/readyz',{signal,cache:'no-store'});
    const body = await res.json();
    if (signal.aborted) return;
    $('health').replaceChildren();
    for (const [key,name] of [['postgres','PostgreSQL'],['redpanda','Redpanda']]) {
      const ok = body.checks?.[key] === 'ok';
      const tag = document.createElement('span');
      tag.className = ok ? 'connected' : 'alert';
      tag.append(document.createElement('i'),name+(ok ? ' ready' : ' unavailable'));
      tag.firstChild.className = 'dot';
      $('health').append(tag);
    }
  } catch {
    if (!signal.aborted) $('health').textContent = 'Readiness unavailable';
  }
}

async function refresh(force = false) {
  if (pending && !pending.signal.aborted) return;
  const controller = new AbortController();
  pending = controller;
  const signal = controller.signal;
  $('refresh').disabled = true;
  const health = page === 'diagnostics' ? readiness(signal) : null;
  try {
    if (!activeRun || (!force && report && !reportError && Date.parse(report.end) >= newest)) return;
    const res = await fetch('/fleet?run='+encodeURIComponent(activeRun.slice(0,-1)),{signal});
    if (!res.ok) throw new Error('Unable to read stored telemetry');
    const data = await res.json();
    if (signal.aborted || data.run+'-' !== activeRun) return;
    report = data.samples ? data : null;
    flagged.clear();
    for (const incident of data.incidents) flagged.add(incident.id);
    dirty = true;
    reportError = '';
    $('badge').hidden = !data.incidents.length;
    $('badge').textContent = data.incidents.length;
  } catch (err) {
    if (!signal.aborted) reportError = 'History unavailable. Check database readiness and refresh.';
  } finally {
    await health;
    if (pending === controller) {
      pending = null;
      $('refresh').disabled = false;
      if (page !== 'map') drawReport();
    }
  }
}

function drawReport() {
  $('health').hidden = page !== 'diagnostics';
  const content = $('content');
  content.replaceChildren();
  $('period').textContent = '';
  if (!report) {
    content.textContent = reportError || (activeRun ? 'Waiting for stored readings…' : 'Start an NYC replay to see ride analytics.');
    return;
  }
  const r = report;
  const seconds = 1 + Math.round((Date.parse(r.end)-Date.parse(r.start))/1000);
  const cars = Object.values(r.cars);
  const gaps = Math.max(0,vehicles.size*seconds-r.samples);
  const late = Date.now()-Date.parse(r.end) > 60000;
  $('period').textContent = r.run+' · '+r.start.slice(0,10)+' · '+timeLabel(r.start)+' – '+timeLabel(r.end)+' UTC · '+seconds+'s';
  if (reportError || late) {
    const warning = document.createElement('p');
    warning.className = 'alert';
    warning.textContent = reportError || 'Historical window · Last stored reading '+age(Date.now()-Date.parse(r.end))+' ago';
    content.append(warning);
  }
  if (page === 'overview') overview(r,cars,gaps);
  else diagnostics(r,cars,gaps);
}

// Only numeric metrics and fixed labels enter markup. Vehicle IDs use textContent.
function cards(items) {
  const box = document.createElement('div');
  box.className = 'cards';
  for (const [label,value,caption] of items) {
    const card = document.createElement('div');
    card.className = 'card';
    const metric = document.createElement('strong');
    metric.textContent = value;
    const note = document.createElement('small');
    note.textContent = caption;
    card.append(label,metric,note);
    box.append(card);
  }
  $('content').append(box);
}

function panel(heading,description) {
  const box = document.createElement('div');
  box.className = 'panel';
  const h = document.createElement('h2');
  h.textContent = heading;
  const p = document.createElement('p');
  p.textContent = description;
  box.append(h,p);
  $('content').append(box);
  return box;
}

function overview(r,cars,gaps) {
  const total = r.occupied_km+r.empty_km;
  const km = cars.reduce((n,c) => n+c.km,0);
  const drain = cars.reduce((n,c) => n+c.drain,0);
  cards([
    ['Utilization',pct(r.occupied,r.samples),format(r.occupied)+' occupied seconds'],
    ['Driving to pickup',r.empty_km.toFixed(2)+' km',pct(r.empty_km,total)+' of travel'],
    ['With riders',r.occupied_km.toFixed(2)+' km',total.toFixed(2)+' km total'],
    ['Battery use',km ? (drain/km).toFixed(3) : '—','Percentage points per km']
  ]);
  const box = panel('Ride activity','Share of observed cars in each state · 10-second intervals');
  const legend = document.createElement('div');
  legend.className = 'legend';
  legend.innerHTML = '<span class="moving"><i class="dot"></i>Occupied</span><span class="pickup"><i class="dot"></i>To pickup</span><span class="stale"><i class="dot"></i>Idle</span>';
  const bars = document.createElement('div');
  bars.className = 'bars';
  r.buckets.forEach((b,i) => {
    const col = document.createElement('div');
    col.className = 'column';
    col.title = timeLabel(Date.parse(r.start)+i*10000)+' UTC · '+pct(b.occupied,b.samples)+' occupied · '+pct(b.pickup,b.samples)+' to pickup';
    for (const [cls,n] of [['moving',b.occupied],['pickup',b.pickup],['stale',b.samples-b.occupied-b.pickup]]) {
      const seg = document.createElement('i');
      seg.className = cls;
      seg.style.height = (b.samples ? 100*n/b.samples : 0)+'%';
      col.append(seg);
    }
    bars.append(col);
  });
  const axis = document.createElement('div');
  axis.className = 'axis';
  for (const at of [r.start,r.end]) axis.append(Object.assign(document.createElement('span'),{textContent:timeLabel(at)}));
  box.append(legend,bars,axis);
  cards([
    ['Vehicles',format(cars.length),'Reported in window'],
    ['Stored readings',format(r.samples),'One per car per second'],
    ['Missing seconds',format(gaps),'Across known vehicles'],
    ['Ingestion delay',Math.round(r.delay_ms)+' ms','Mean time to storage']
  ]);
}

function inspectRow(box,id,label,info) {
  const row = document.createElement('button');
  row.className = 'inspection';
  const words = document.createElement('span');
  const secondary = document.createElement('small');
  secondary.textContent = info;
  words.append(shortID(id)+' · '+label,secondary);
  const action = document.createElement('span');
  action.className = 'inspect';
  action.textContent = 'View on map';
  row.append(words,action);
  row.onclick = () => {
    clearFilters();
    showPage('map');
    selectVehicle(id);
    rows.get(id)?.scrollIntoView({block:'nearest'});
  };
  box.append(row);
}

function diagnostics(r,cars,gaps) {
  const gps = r.incidents.filter(i => i.kind === 'gps').length;
  const eligible = cars.filter(c => c.longest_km>=1-1e-9).length;
  cards([
    ['Frozen GPS',gps,'Possible incidents'],
    ['High drain',r.incidents.length-gps,'Possible incidents'],
    ['Missing seconds',format(gaps),'Across known vehicles'],
    ['Drain assessed',eligible+' / '+cars.length,'Continuous drive ≥ 1 km']
  ]);
  const box = panel('Vehicle incidents',r.incidents.length ?
    'Review these symptoms before taking a car out of service.' : 'No GPS or battery flags in the selected window.');
  for (const i of r.incidents) {
    inspectRow(box,i.id,evidence(i),timeLabel(i.start)+' – '+timeLabel(i.end)+' UTC');
  }
  const gapsBox = panel('Telemetry coverage',gaps ? 'Missing readings are excluded from consecutive checks.' :
    'Every known car reported each second of this window.');
  const seconds = 1+Math.round((Date.parse(r.end)-Date.parse(r.start))/1000);
  for (const id of vehicles.keys()) {
    const missing = seconds-(r.cars[id]?.samples || 0);
    if (missing>0) inspectRow(gapsBox,id,missing+' missing seconds','Within the stored window');
  }
  panel('Detection rules','GPS must stay unchanged for 10 consecutive seconds above 10 km/h. Battery use must exceed 0.75 percentage points per km over at least 1 km of continuous driving. '+(cars.length-eligible)+' vehicles have insufficient driving data for the battery check.');
}

initMap();
connect();
setInterval(render,1000);
setInterval(() => { if (!document.hidden) refresh(); },10000);
