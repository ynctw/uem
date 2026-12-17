let sse = null;
const MAX_LIVE_ITEMS = 100;
const cache = { backends: [], aliases: [], voices: [], clients: [], exposures: [], modules: [], storage: null };
let lastSettings = {};
// Catalogue defaults come from /api/admin/status so the GUI cannot drift from the server.
let serverDefaults = {};
const defSup = () => (serverDefaults.supported_parameters || ['temperature','top_p','max_tokens','stop','seed','tools','tool_choice']).join(',');
const defIn = () => (serverDefaults.input_modalities || ['text','image']).join(',');
const defOut = () => (serverDefaults.output_modalities || ['text']).join(',');

function toast(msg, ok = true) {
  const el = document.getElementById('toast');
  el.textContent = msg;
  el.className = ok ? 'ok' : 'err';
  clearTimeout(window._toastTimer);
  window._toastTimer = setTimeout(() => el.classList.add('hidden'), 4500);
}

async function runSafe(fn, okMsg) {
  try {
    await fn();
    if (okMsg) toast(okMsg, true);
  } catch (e) {
    toast(e.message || String(e), false);
  }
}

async function api(path, opts = {}) {
  const res = await fetch(path, {
    credentials: 'same-origin',
    headers: { 'Content-Type': 'application/json', ...(opts.headers || {}) },
    ...opts
  });
  const text = await res.text();
  let data = {};
  try { data = JSON.parse(text); } catch { data = { raw: text }; }
  if (!res.ok) throw new Error(data.error || ('HTTP ' + res.status));
  return data;
}

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}
const csv = id => document.getElementById(id).value.split(',').map(s => s.trim()).filter(Boolean);
const enPill = v => `<span class="pill ${v ? 'ok' : 'err'}">${v ? 'ON' : 'OFF'}</span>`;

async function checkAuth() {
  try {
    const me = await api('/api/auth/me');
    document.getElementById('loginView').style.display = 'none';
    document.getElementById('appView').classList.remove('hidden');
    document.getElementById('actorLabel').textContent = me.actor;
    if (me.username) document.getElementById('pwUser').value = me.username;
    await refreshAll();
  } catch {
    stopInspector();
    document.getElementById('appView').classList.add('hidden');
    document.getElementById('loginView').style.display = 'block';
  }
}

document.getElementById('loginBox').addEventListener('submit', async (ev) => {
  ev.preventDefault();
  try {
    await api('/api/auth/login', { method: 'POST', body: JSON.stringify({
      username: document.getElementById('loginUser').value,
      password: document.getElementById('loginPass').value
    })});
    document.getElementById('loginErr').textContent = '';
    await checkAuth();
  } catch (e) {
    document.getElementById('loginErr').textContent = e.message;
  }
});

document.querySelectorAll('#tabs button').forEach(btn => {
  btn.addEventListener('click', () => {
    document.querySelectorAll('#tabs button').forEach(b => b.classList.remove('active'));
    btn.classList.add('active');
    document.querySelectorAll('main > section').forEach(s => s.classList.add('hidden'));
    document.getElementById('tab-' + btn.dataset.tab).classList.remove('hidden');
    if (btn.dataset.tab === 'logs') runSafe(loadLogs);
  });
});

// Delegated table and module card action handler (zero inline onclick -> strict CSP)
document.body.addEventListener('click', (ev) => {
  const btn = ev.target.closest('button[data-action]');
  if (!btn) return;
  const act = btn.dataset.action;
  const id = btn.dataset.id;
  if (act === 'del-backend') runSafe(async () => { await api('/api/admin/backends/' + encodeURIComponent(id), { method:'DELETE' }); await refreshAll(); }, 'Endpoint deleted');
  else if (act === 'edit-backend') {
    const b = cache.backends.find(x => x.id === id);
    if (!b) return;
    document.getElementById('bId').value = b.id;
    document.getElementById('bName').value = b.name;
    document.getElementById('bKind').value = b.kind;
    document.getElementById('bUrl').value = b.base_url;
    document.getElementById('bKey').value = '';
    document.getElementById('bClearKey').checked = false;
    document.getElementById('bVoices').value = (b.manual_voices || []).join(',');
    document.getElementById('bEnabled').checked = !!b.enabled;
    toast('Loaded endpoint "' + b.name + '" for editing', true);
  } else if (act === 'del-alias') runSafe(async () => { await api('/api/admin/aliases/' + encodeURIComponent(id), { method:'DELETE' }); await refreshAll(); }, 'Alias deleted');
  else if (act === 'edit-alias') {
    const a = cache.aliases.find(x => x.id === id);
    if (!a) return;
    document.getElementById('aId').value = a.id;
    document.getElementById('aName').value = a.alias_name;
    setFkValue(document.getElementById('aBackend'), a.backend_id);
    document.getElementById('aUpstream').value = a.upstream_model;
    document.getElementById('aModality').value = a.modality;
    document.getElementById('aCtx').value = a.context_override ?? '';
    document.getElementById('aInMod').value = (a.input_modalities || []).join(',');
    document.getElementById('aOutMod').value = (a.output_modalities || []).join(',');
    document.getElementById('aSupParams').value = (a.supported_parameters || []).join(',');
    document.getElementById('aParams').value = JSON.stringify(a.default_params || {});
    document.getElementById('aEnabled').checked = !!a.enabled;
    toast('Loaded alias "' + a.alias_name + '" for editing', true);
  } else if (act === 'del-voice') runSafe(async () => { await api('/api/admin/voice-aliases/' + encodeURIComponent(id), { method:'DELETE' }); await refreshAll(); }, 'Voice alias deleted');
  else if (act === 'edit-voice') {
    const v = cache.voices.find(x => x.id === id);
    if (!v) return;
    document.getElementById('vId').value = v.id;
    document.getElementById('vAlias').value = v.alias_name;
    setFkValue(document.getElementById('vBackend'), v.backend_id);
    document.getElementById('vUpstream').value = v.upstream_voice;
    document.getElementById('vModel').value = v.upstream_model || '';
    document.getElementById('vEnabled').checked = !!v.enabled;
    toast('Loaded voice alias "' + v.alias_name + '" for editing', true);
  } else if (act === 'del-client') runSafe(async () => { await api('/api/admin/clients/' + encodeURIComponent(id), { method:'DELETE' }); await refreshAll(); }, 'Client deleted');
  else if (act === 'edit-client') {
    const c = cache.clients.find(x => x.id === id);
    if (!c) return;
    document.getElementById('cId').value = c.id;
    document.getElementById('cName').value = c.name;
    document.getElementById('cDesc').value = c.description || '';
    document.getElementById('cDesc').dataset.pristine = '1';
    document.getElementById('cAllowAll').checked = !!c.allow_all_models;
    document.getElementById('cCapture').checked = !!c.capture_bodies;
    document.getElementById('cEnabled').checked = !!c.enabled;
    document.getElementById('cDefaults').value = JSON.stringify(c.default_params || {});
    toast('Loaded client "' + c.name + '" for editing', true);
  } else if (act === 'del-exposure') runSafe(async () => { await api('/api/admin/exposures/' + encodeURIComponent(id), { method:'DELETE' }); await refreshAll(); }, 'Exposure deleted');
  else if (act === 'edit-exposure') {
    const e = cache.exposures.find(x => x.id === id);
    if (!e) return;
    document.getElementById('eId').value = e.id;
    setFkValue(document.getElementById('eClient'), e.client_id);
    document.getElementById('eModel').value = e.model_name;
    setFkValue(document.getElementById('eBackend'), e.backend_id || '');
    document.getElementById('eUpstream').value = e.upstream_model || '';
    document.getElementById('eCtx').value = e.context_override ?? '';
    document.getElementById('eInMod').value = (e.input_modalities || []).join(',');
    document.getElementById('eOutMod').value = (e.output_modalities || []).join(',');
    document.getElementById('eSupParams').value = (e.supported_parameters || []).join(',');
    document.getElementById('eOverrides').value = JSON.stringify(e.param_overrides || {});
    document.getElementById('eEnabled').checked = !!e.enabled;
    toast('Loaded exposure "' + e.model_name + '" for editing', true);
  } else if (act === 'revoke-key') runSafe(async () => { await api('/api/admin/keys/' + encodeURIComponent(id), { method:'DELETE' }); await refreshAll(); }, 'Key revoked');
  else if (act === 'view-body') runSafe(async () => { await viewBody(id); });
  else if (act === 'save-pcm') runSafe(async () => { await savePcmModule(id); }, 'Saved module settings');
});

document.getElementById('btnResetBackend').addEventListener('click', () => {
  ['bId','bName','bUrl','bKey','bVoices'].forEach(i => document.getElementById(i).value = '');
  document.getElementById('bKind').value = 'llamacpp';
  document.getElementById('bClearKey').checked = false;
  document.getElementById('bEnabled').checked = true;
});
document.getElementById('btnResetAlias').addEventListener('click', () => {
  ['aId','aName','aUpstream','aCtx'].forEach(i => document.getElementById(i).value = '');
  document.getElementById('aBackend').selectedIndex = 0;
  document.getElementById('aModality').value = 'text';
  document.getElementById('aInMod').value = defIn();
  document.getElementById('aOutMod').value = defOut();
  document.getElementById('aSupParams').value = defSup();
  document.getElementById('aParams').value = '{}';
  document.getElementById('aEnabled').checked = true;
});
document.getElementById('btnResetVoice').addEventListener('click', () => {
  ['vId','vAlias','vUpstream','vModel'].forEach(i => document.getElementById(i).value = '');
  document.getElementById('vBackend').selectedIndex = 0;
  document.getElementById('vEnabled').checked = true;
});
document.getElementById('btnResetClient').addEventListener('click', () => {
  ['cId','cName','cDesc'].forEach(i => document.getElementById(i).value = '');
  delete document.getElementById('cDesc').dataset.pristine;
  document.getElementById('cDefaults').value = '{}';
  document.getElementById('cAllowAll').checked = true;
  document.getElementById('cCapture').checked = false;
  document.getElementById('cEnabled').checked = true;
});
document.getElementById('btnResetExposure').addEventListener('click', () => {
  ['eId','eModel','eUpstream','eCtx'].forEach(i => document.getElementById(i).value = '');
  document.getElementById('eClient').selectedIndex = 0;
  document.getElementById('eBackend').selectedIndex = 0;
  document.getElementById('eInMod').value = defIn();
  document.getElementById('eOutMod').value = defOut();
  document.getElementById('eSupParams').value = defSup();
  document.getElementById('eOverrides').value = '{}';
  document.getElementById('eEnabled').checked = true;
});

async function loadPanel(name, promise, fallback) {
  try {
    return { name, data: await promise, error: '' };
  } catch (e) {
    return { name, data: fallback, error: e.message || String(e) };
  }
}

function panelErrors(list) {
  const bad = list.filter(l => l.error);
  return bad.length ? 'Failed: ' + bad.map(l => l.name + ' (' + l.error + ')').join('; ') : '';
}

function fkSelects() {
  const backOpts = () => cache.backends.map(b => ({ v: b.id, t: b.name + ' — ' + b.id }));
  const clientOpts = () => cache.clients.map(c => ({ v: c.id, t: c.name + ' — ' + c.id }));
  return [
    { id: 'owuClient', opts: clientOpts, blank: 'all clients', extra: { v: '', t: 'all clients' } },
    { id: 'aBackend', opts: backOpts, blank: 'backend id…' },
    { id: 'vBackend', opts: backOpts, blank: 'TTS backend id…' },
    { id: 'eClient', opts: clientOpts, blank: 'client id…' },
    { id: 'eBackend', opts: backOpts, blank: 'no pin', extra: { v: '', t: 'no pin' } },
    { id: 'expClientFilter', opts: clientOpts, blank: 'all clients', extra: { v: '', t: 'all clients' } },
    { id: 'kClientId', opts: clientOpts, blank: 'client id…', extra: { v: '', t: 'select client…' } },
  ];
}

function setFkValue(sel, value) {
  const v = value || '';
  if (![...sel.options].some(o => o.value === v)) {
    const opt = document.createElement('option');
    opt.value = v;
    opt.textContent = v ? 'custom: ' + v : '(blank)';
    sel.appendChild(opt);
  }
  sel.value = v;
}

function renderFkSelects() {
  for (const s of fkSelects()) {
    const el = document.getElementById(s.id);
    if (!el || el.tagName !== 'SELECT') continue;
    const cur = el.value;
    el.innerHTML = '';
    if (s.extra) {
      const o = document.createElement('option');
      o.value = s.extra.v;
      o.textContent = s.extra.t;
      el.appendChild(o);
    }
    for (const o of s.opts()) {
      const opt = document.createElement('option');
      opt.value = o.v;
      opt.textContent = o.t;
      el.appendChild(opt);
    }
    const escOpt = document.createElement('option');
    escOpt.value = s.blank;
    escOpt.textContent = 'custom id… (' + s.blank + ')';
    el.appendChild(escOpt);
    if (cur) {
      setFkValue(el, cur);
    } else if (s.extra) {
      el.value = '';
    }
  }
}

function installFkEscape() {
  const sentinel = Symbol('fkEscape');
  const swap = (ev) => {
    const el = ev.target;
    if (el.tagName !== 'SELECT') return;
    const cfg = fkSelects().find(s => s.id === el.id);
    if (!cfg || el.value !== cfg.blank) return;
    const input = document.createElement('input');
    input.id = el.id;
    input.placeholder = cfg.blank;
    input[sentinel] = cfg;
    if (el.className) input.className = el.className;
    if (el.style.cssText) input.style.cssText = el.style.cssText;
    el.replaceWith(input);
    input.focus();
  };
  document.body.addEventListener('change', swap, true);
  const restore = (ev) => {
    const input = ev.target;
    const cfg = input[sentinel];
    if (!cfg) return;
    const sel = document.createElement('select');
    sel.id = cfg.id;
    if (input.className) sel.className = input.className;
    if (input.style.cssText) sel.style.cssText = input.style.cssText;
    input.replaceWith(sel);
    renderFkSelects();
    setFkValue(sel, input.value.trim());
    if (cfg.id === 'expClientFilter') renderExposures();
  };
  document.body.addEventListener('focusout', restore, true);
}

// ---- Per-client Modules rendering ----
function renderPcmModules(modData) {
  document.getElementById('pcmDirLabel').textContent = modData.modules_dir || '/data/modules';
  const errs = modData.errors || [];
  const errEl = document.getElementById('pcmErrors');
  if (errs.length) {
    errEl.innerHTML = errs.map(e => `<div class="mono">${esc(e.file_name)}: ${esc(e.error)}</div>`).join('');
    errEl.classList.remove('hidden');
  } else {
    errEl.innerHTML = '';
    errEl.classList.add('hidden');
  }

  const all = modData.modules || [];
  cache.modules = all;

  // Apply optional built-in OWU manifest metadata overrides if present
  const owuOverride = all.find(m => m.manifest && m.manifest.builtin === 'owu');
  document.getElementById('owuCardTitle').textContent = owuOverride ? owuOverride.manifest.name : 'Open WebUI Sync';
  document.getElementById('owuCardDesc').textContent = (owuOverride && owuOverride.manifest.description)
    ? owuOverride.manifest.description
    : 'Syncs live model context lengths and capabilities into Open WebUI.';

  const customMods = all.filter(m => !(m.manifest && m.manifest.builtin === 'owu'));
  const grid = document.getElementById('pcmCustomGrid');
  if (!customMods.length) {
    grid.innerHTML = `<div class="card"><span class="muted">No custom JSON module files found in <span class="mono">${esc(modData.modules_dir || '/data/modules')}</span>. Drop a <span class="mono">.json</span> module manifest there and click <strong>Refresh Modules</strong>.</span></div>`;
    return;
  }

  grid.innerHTML = customMods.map(item => {
    const m = item.manifest;
    const vals = item.values || {};
    const secrets = new Set(item.has_secrets || []);
    const tags = (m.tags || []).map(t => `<span class="pill info">${esc(t)}</span>`).join(' ');
    const fieldsHtml = (m.fields || []).map(f => {
      const fid = `pcm:${esc(m.id)}:${esc(f.key)}`;
      const cur = vals[f.key];
      const desc = f.description ? `<span class="muted">${esc(f.description)}</span>` : '';
      if (f.type === 'boolean') {
        return `<div class="pcm-field"><label><input type="checkbox" data-pcm-mod="${esc(m.id)}" data-pcm-key="${esc(f.key)}" data-pcm-type="boolean" ${cur ? 'checked' : ''} /> ${esc(f.label)}</label>${desc}</div>`;
      }
      if (f.type === 'select') {
        const opts = (f.options || []).map(o => `<option value="${esc(o)}" ${cur === o ? 'selected' : ''}>${esc(o)}</option>`).join('');
        return `<div class="pcm-field"><label for="${fid}">${esc(f.label)}</label><select id="${fid}" data-pcm-mod="${esc(m.id)}" data-pcm-key="${esc(f.key)}" data-pcm-type="select">${opts}</select>${desc}</div>`;
      }
      if (f.type === 'textarea' || f.type === 'json') {
        const textVal = f.type === 'json' ? (cur !== undefined ? JSON.stringify(cur, null, 2) : '{}') : (cur ?? '');
        return `<div class="pcm-field"><label for="${fid}">${esc(f.label)}</label><textarea id="${fid}" rows="3" class="${f.type === 'json' ? 'mono' : ''}" placeholder="${esc(f.placeholder || '')}" data-pcm-mod="${esc(m.id)}" data-pcm-key="${esc(f.key)}" data-pcm-type="${esc(f.type)}">${esc(textVal)}</textarea>${desc}</div>`;
      }
      if (f.type === 'password') {
        const ph = secrets.has(f.key) ? 'Stored (leave blank to keep)' : (f.placeholder || '');
        return `<div class="pcm-field"><label for="${fid}">${esc(f.label)}</label>
          <div class="row" style="margin-bottom:0">
            <input id="${fid}" type="password" placeholder="${esc(ph)}" style="flex:1" data-pcm-mod="${esc(m.id)}" data-pcm-key="${esc(f.key)}" data-pcm-type="password" />
            <label><input type="checkbox" data-pcm-clear-mod="${esc(m.id)}" data-pcm-clear-key="${esc(f.key)}" /> Clear</label>
          </div>${desc}</div>`;
      }
      const itype = f.type === 'number' ? 'number' : 'text';
      return `<div class="pcm-field"><label for="${fid}">${esc(f.label)}</label><input id="${fid}" type="${itype}" value="${esc(cur ?? '')}" placeholder="${esc(f.placeholder || '')}" data-pcm-mod="${esc(m.id)}" data-pcm-key="${esc(f.key)}" data-pcm-type="${esc(f.type)}" />${desc}</div>`;
    }).join('');
    const notesHtml = m.notes ? `<div class="muted" style="margin-top:6px">${esc(m.notes)}</div>` : '';
    const clientBadge = m.client_id ? `<span class="pill info mono">client: ${esc(m.client_id)}</span>` : '';
    return `<div class="card" data-pcm-card="${esc(m.id)}">
      <div class="row" style="justify-content:space-between; margin-bottom:6px">
        <h2 style="margin:0">${esc(m.name)}</h2>
        <div>${enPill(m.enabled)} ${clientBadge} ${tags}</div>
      </div>
      <div class="muted" style="margin-bottom:10px">${esc(m.description || '')} <span class="mono">(${esc(item.file_name)})</span></div>
      ${fieldsHtml || '<div class="muted">No configurable fields defined in manifest.</div>'}
      ${(m.fields && m.fields.length) ? `<div class="row" style="margin-top:8px; margin-bottom:0"><button class="btn" data-action="save-pcm" data-id="${esc(m.id)}">Save ${esc(m.name)}</button></div>` : ''}
      ${notesHtml}
    </div>`;
  }).join('');
}

async function savePcmModule(modId) {
  const card = document.querySelector(`[data-pcm-card="${CSS.escape(modId)}"]`);
  if (!card) return;
  const values = {};
  const clear_fields = [];
  card.querySelectorAll('[data-pcm-key]').forEach(el => {
    const key = el.dataset.pcmKey;
    const type = el.dataset.pcmType;
    if (type === 'boolean') values[key] = el.checked;
    else if (type === 'number') {
      const raw = el.value.trim();
      if (raw === '') {
        clear_fields.push(key);
      } else {
        const n = Number(raw);
        if (!Number.isFinite(n)) throw new Error(key + ': enter a valid number');
        values[key] = n;
      }
    } else if (type === 'json') {
      const raw = el.value.trim();
      try {
        values[key] = JSON.parse(raw || '{}');
      } catch (e) {
        throw new Error(key + ': invalid JSON (' + e.message + ')');
      }
    } else if (type === 'password') {
      if (el.value !== '') values[key] = el.value;
    } else {
      values[key] = el.value;
    }
  });
  card.querySelectorAll('[data-pcm-clear-key]').forEach(el => {
    if (el.checked) clear_fields.push(el.dataset.pcmClearKey);
  });
  await api('/api/admin/modules/' + encodeURIComponent(modId) + '/settings', {
    method: 'POST',
    body: JSON.stringify({ values, clear_fields })
  });
  await refreshAll();
}

// ---- Storage verification UI (UEM Administration) ----
function computeStorageVerification(st) {
  const curScratch = document.getElementById('stScratchPath').value.trim();
  const curLog = document.getElementById('stLogPath').value.trim();
  const scratchOk = !!curScratch && st?.scratch_verified_path === curScratch;
  const logOk = !!curLog && st?.log_verified_path === curLog;
  return { scratchOk, logOk };
}

function renderStorageState(st, opts = {}) {
  cache.storage = st;
  const sp = document.getElementById('stScratchPath');
  const lp = document.getElementById('stLogPath');
  if (opts.force || (!sp.dataset.dirty && document.activeElement !== sp)) {
    sp.value = st.scratch_path || '';
    delete sp.dataset.dirty;
  }
  if (opts.force || (!lp.dataset.dirty && document.activeElement !== lp)) {
    lp.value = st.log_path || '';
    delete lp.dataset.dirty;
  }
  const { scratchOk, logOk } = computeStorageVerification(st);
  updateStorageBadges(scratchOk, logOk, st.logging_enabled, st);
}

function updateStorageBadges(scratchOk, logOk, enabled, st) {
  const spPill = document.getElementById('stScratchPill');
  const lpPill = document.getElementById('stLogPill');
  const cb = document.getElementById('stLoggingEnabled');
  const meta = document.getElementById('stStorageMeta');

  spPill.textContent = scratchOk ? ('Verified (' + (st?.scratch_verified_fs || 'ok') + ')') : 'Untested';
  spPill.className = 'pill ' + (scratchOk ? 'ok' : 'warn');
  lpPill.textContent = logOk ? ('Verified (' + (st?.log_verified_fs || 'ok') + ')') : 'Untested';
  lpPill.className = 'pill ' + (logOk ? 'ok' : 'warn');

  const both = !!(scratchOk && logOk);
  cb.disabled = !both;
  cb.checked = both && !!enabled;
  if (st && st.active_logging_enabled && st.active_paths) {
    meta.textContent = 'Active: scratch=' + st.active_paths.scratch_dir + ', logs=' + st.active_paths.log_dir;
  } else if (st && st.logging_enabled && !st.active_logging_enabled) {
    meta.textContent = 'Warning: logging was enabled in config, but is paused (network mount unavailable on boot). Re-test both paths and click Apply.';
  } else if (!both) {
    meta.textContent = 'Test both network locations green to unlock logging.';
  } else {
    meta.textContent = 'Both locations verified. Check Enable Logging and click Apply.';
  }
}

document.getElementById('stScratchPath').addEventListener('input', (ev) => {
  ev.target.dataset.dirty = '1';
  const st = cache.storage || {};
  const { scratchOk, logOk } = computeStorageVerification(st);
  updateStorageBadges(scratchOk, logOk, scratchOk && logOk && st.logging_enabled, st);
});
document.getElementById('stLogPath').addEventListener('input', (ev) => {
  ev.target.dataset.dirty = '1';
  const st = cache.storage || {};
  const { scratchOk, logOk } = computeStorageVerification(st);
  updateStorageBadges(scratchOk, logOk, scratchOk && logOk && st.logging_enabled, st);
});

async function refreshAll() {
  const [st, bk, al, va, cl, ks, md, sg] = await Promise.all([
    loadPanel('status', api('/api/admin/status'), {}),
    loadPanel('backends', api('/api/admin/backends'), {}),
    loadPanel('aliases', api('/api/admin/aliases'), {}),
    loadPanel('voice aliases', api('/api/admin/voice-aliases'), {}),
    loadPanel('clients', api('/api/admin/clients'), {}),
    loadPanel('keys', api('/api/admin/keys'), {}),
    loadPanel('modules', api('/api/admin/modules'), { modules: [], errors: [] }),
    loadPanel('storage', api('/api/admin/storage'), {}),
  ]);
  cache.backends = bk.data.backends || [];
  cache.aliases = al.data.aliases || [];
  cache.voices = va.data.voice_aliases || [];
  cache.clients = cl.data.clients || [];
  cache.exposures = cl.data.exposures || [];
  const loadErr = panelErrors([st, bk, al, va, cl, ks, md, sg]);
  renderFkSelects();

  // Overview KPIs
  document.getElementById('kpiBackends').textContent =
    (st.data.healthy_backends_count ?? 0) + ' / ' + (st.data.backends_count ?? 0);
  document.getElementById('kpiModels').textContent = st.data.discovered_models_count ?? 0;
  document.getElementById('kpiAliases').textContent =
    (st.data.aliases_count ?? 0) + ' / ' + (st.data.voice_aliases_count ?? 0);
  document.getElementById('kpiClients').textContent = st.data.clients_count ?? 0;
  document.getElementById('kpiModules').textContent = (st.data.modules_count ?? 0) + ' (+ OWU)';
  document.getElementById('kpiLogging').innerHTML = st.data.logging_enabled
    ? '<span class="pill ok">ENABLED</span>'
    : '<span class="pill warn">DISABLED</span>';
  const owu = st.data.owu || {};
  document.getElementById('kpiOwu').innerHTML = owu.enabled
    ? '<span class="pill ok">ON</span>'
    : '<span class="pill err">OFF</span>';

  document.getElementById('statusPre').textContent =
    (st.error ? 'Status fetch failed: ' + st.error + '\n\n' : '') + JSON.stringify(st.data, null, 2);
  const banner = document.getElementById('loadErr');
  banner.textContent = loadErr;
  banner.classList.toggle('hidden', !loadErr);

  const sett = st.data.settings || {};
  if (!st.error) lastSettings = sett;
  if (st.data.defaults) serverDefaults = st.data.defaults;

  document.getElementById('owuEnabled').checked = !!owu.enabled;
  document.getElementById('owuCaps').checked = !!owu.sync_capabilities;
  document.getElementById('owuClearKey').checked = false;
  document.getElementById('owuUrl').value = owu.base_url || '';
  document.getElementById('owuKey').value = '';
  document.getElementById('owuKey').placeholder = owu.has_api_key ? 'Stored (leave blank to keep)' : 'OWU API Key (sk-...)';
  document.getElementById('owuRatio').value = owu.compact_ratio || 1.0;
  setFkValue(document.getElementById('owuClient'), owu.client_id || '');
  document.getElementById('owuMsg').textContent = owu.last_sync_status ? ('Last sync: ' + owu.last_sync_status + ' (' + (owu.last_sync_at || '') + ')') : '';

  document.getElementById('setCapture').checked = !!sett.global_capture_bodies;
  document.getElementById('setFlush').value = sett.flush_interval_minutes ?? '';
  document.getElementById('setArchive').value = sett.archive_after_days ?? '';
  document.getElementById('setPoll').value = sett.poll_interval_seconds ?? '';

  document.getElementById('logsDisabledBanner').classList.toggle('hidden', !!st.data.logging_enabled);
  document.getElementById('btnFlush').disabled = !st.data.logging_enabled;

  renderPcmModules(md.data || {});
  if (!sg.error && sg.data) renderStorageState(sg.data);

  document.getElementById('backendsTbody').innerHTML = cache.backends.map(b => `<tr>
    <td><strong>${esc(b.name)}</strong></td><td><span class="pill info">${esc(b.kind)}</span></td>
    <td class="mono">${esc(b.base_url)}</td>
    <td>${enPill(b.enabled)}</td>
    <td><span class="pill ${b.healthy ? 'ok' : 'err'}">${b.healthy ? 'UP' : 'DOWN'}</span> <span class="muted">${esc(b.last_error || '')}</span></td>
    <td class="mono">${esc(b.id)}</td>
    <td><button class="btn sec sm" data-action="edit-backend" data-id="${esc(b.id)}">Edit</button>
        <button class="btn danger sm" data-action="del-backend" data-id="${esc(b.id)}">Delete</button></td></tr>`).join('');

  document.getElementById('discModelsTbody').innerHTML = (bk.data.discovered_models || []).map(m => `<tr>
    <td class="mono">${esc(m.upstream_id)}</td><td>${esc(m.modality)}</td>
    <td class="mono">${m.context_length ?? '-'}</td><td class="mono">${esc(m.backend_id)}</td></tr>`).join('');

  document.getElementById('discVoicesTbody').innerHTML = (bk.data.discovered_voices || []).map(v => `<tr>
    <td class="mono">${esc(v.upstream_voice)}</td><td class="mono">${esc(v.backend_id)}</td>
    <td class="muted">${esc(v.updated_at)}</td></tr>`).join('');

  document.getElementById('aliasesTbody').innerHTML = cache.aliases.map(a => `<tr>
    <td class="mono"><strong>${esc(a.alias_name)}</strong></td>
    <td class="mono">${esc(a.upstream_model)}</td><td>${esc(a.modality)}</td>
    <td>${enPill(a.enabled)}</td>
    <td class="mono">${a.context_override ?? 'auto'}</td>
    <td class="mono">${esc(JSON.stringify(a.default_params))}</td>
    <td><button class="btn sec sm" data-action="edit-alias" data-id="${esc(a.id)}">Edit</button>
        <button class="btn danger sm" data-action="del-alias" data-id="${esc(a.id)}">Delete</button></td></tr>`).join('');

  document.getElementById('voicesTbody').innerHTML = cache.voices.map(v => `<tr>
    <td class="mono"><strong>${esc(v.alias_name)}</strong></td>
    <td class="mono">${esc(v.upstream_voice)}</td><td class="mono">${esc(v.upstream_model || '-')}</td>
    <td>${enPill(v.enabled)}</td>
    <td class="mono">${esc(v.backend_id)}</td>
    <td><button class="btn sec sm" data-action="edit-voice" data-id="${esc(v.id)}">Edit</button>
        <button class="btn danger sm" data-action="del-voice" data-id="${esc(v.id)}">Delete</button></td></tr>`).join('');

  document.getElementById('clientsTbody').innerHTML = cache.clients.map(c => `<tr>
    <td><strong>${esc(c.name)}</strong></td><td class="muted">${esc(c.description || '-')}</td>
    <td class="mono">${esc(c.id)}</td><td>${enPill(c.enabled)}</td>
    <td>${c.allow_all_models}</td><td>${c.capture_bodies}</td>
    <td class="mono">${esc(JSON.stringify(c.default_params))}</td>
    <td><button class="btn sec sm" data-action="edit-client" data-id="${esc(c.id)}">Edit</button>
        <button class="btn danger sm" data-action="del-client" data-id="${esc(c.id)}">Delete</button></td></tr>`).join('');

  renderExposures();

  // Split API keys cleanly: client keys -> Client Profiles, admin keys -> UEM Administration
  const allKeys = ks.data.keys || [];
  const clientKeys = allKeys.filter(k => k.role === 'client');
  const adminKeys = allKeys.filter(k => k.role === 'admin');

  document.getElementById('clientKeysTbody').innerHTML = clientKeys.map(k => `<tr>
    <td>${esc(k.name)}</td><td class="mono">${esc(k.key_prefix)}...</td>
    <td class="mono">${esc(k.client_id || '-')}</td>
    <td class="muted">${esc(k.last_used_at || 'never')}</td>
    <td><button class="btn danger sm" data-action="revoke-key" data-id="${esc(k.id)}">Revoke</button></td></tr>`).join('');

  document.getElementById('adminKeysTbody').innerHTML = adminKeys.map(k => `<tr>
    <td>${esc(k.name)}</td><td class="mono">${esc(k.key_prefix)}...</td>
    <td class="muted">${esc(k.last_used_at || 'never')}</td>
    <td><button class="btn danger sm" data-action="revoke-key" data-id="${esc(k.id)}">Revoke</button></td></tr>`).join('');
}

document.getElementById('btnLogout').addEventListener('click', () => runSafe(async () => {
  stopInspector();
  await api('/api/auth/logout', { method:'POST' });
  await checkAuth();
}));
document.getElementById('btnPoll').addEventListener('click', () => runSafe(async () => {
  const r = await api('/api/admin/poll', { method:'POST' });
  await refreshAll();
  if (r.owu_sync_error) toast('Polled endpoints, but OWU sync failed: ' + r.owu_sync_error, false);
  else toast('Polled all endpoints', true);
}));
document.getElementById('btnFlush').addEventListener('click', () => runSafe(async () => {
  const r = await api('/api/admin/flush', { method:'POST' });
  toast('Flushed ' + r.flushed_requests + ' reqs, archived ' + r.archived_files + ' files', true);
}));

document.getElementById('btnRefreshModules').addEventListener('click', () => runSafe(async () => {
  const r = await api('/api/admin/modules/refresh', { method: 'POST' });
  renderPcmModules(r);
  await refreshAll();
  const nErr = (r.errors || []).length;
  toast('Refreshed modules (' + (r.modules || []).length + ' loaded' + (nErr ? ', ' + nErr + ' errors' : '') + ')', nErr === 0);
}));

document.getElementById('btnTestScratch').addEventListener('click', () => runSafe(async () => {
  const path = document.getElementById('stScratchPath').value.trim();
  const r = await api('/api/admin/storage/test', {
    method: 'POST',
    body: JSON.stringify({ target: 'scratch', path })
  });
  delete document.getElementById('stScratchPath').dataset.dirty;
  if (r.storage) renderStorageState(r.storage);
  toast('Scratch verified (' + r.fs_type + ' -> ' + r.resolved_path + ')', true);
}));

document.getElementById('btnTestLogs').addEventListener('click', () => runSafe(async () => {
  const path = document.getElementById('stLogPath').value.trim();
  const r = await api('/api/admin/storage/test', {
    method: 'POST',
    body: JSON.stringify({ target: 'logs', path })
  });
  delete document.getElementById('stLogPath').dataset.dirty;
  if (r.storage) renderStorageState(r.storage);
  toast('Log storage verified (' + r.fs_type + ' -> ' + r.resolved_path + ')', true);
}));

document.getElementById('btnSaveStorage').addEventListener('click', () => runSafe(async () => {
  const r = await api('/api/admin/storage', {
    method: 'POST',
    body: JSON.stringify({
      scratch_path: document.getElementById('stScratchPath').value.trim(),
      log_path: document.getElementById('stLogPath').value.trim(),
      logging_enabled: document.getElementById('stLoggingEnabled').checked
    })
  });
  renderStorageState(r, { force: true });
  await refreshAll();
  toast(r.logging_enabled ? 'Logging & Scratch enabled' : 'Logging & Scratch disabled', true);
}));

document.getElementById('btnSaveOwu').addEventListener('click', () => runSafe(async () => {
  await api('/api/admin/owu', { method:'POST', body: JSON.stringify({
    enabled: document.getElementById('owuEnabled').checked,
    sync_capabilities: document.getElementById('owuCaps').checked,
    base_url: document.getElementById('owuUrl').value,
    api_key: document.getElementById('owuKey').value,
    clear_api_key: document.getElementById('owuClearKey').checked,
    compact_ratio: parseFloat(document.getElementById('owuRatio').value) || 1.0,
    client_id: document.getElementById('owuClient').value.trim() || null
  })});
  await refreshAll();
}, 'Saved Open WebUI config'));

document.getElementById('btnSyncOwu').addEventListener('click', () => runSafe(async () => {
  const r = await api('/api/admin/owu/sync', { method:'POST' });
  await refreshAll();
  toast(r.message, true);
}));

function renderExposures() {
  const cf = (document.getElementById('expClientFilter')?.value || '').trim().toLowerCase();
  const rows = cf ? cache.exposures.filter(e => e.client_id.toLowerCase().includes(cf)) : cache.exposures;
  document.getElementById('exposuresTbody').innerHTML = rows.map(e => `<tr>
    <td class="mono">${esc(e.client_id)}</td><td class="mono"><strong>${esc(e.model_name)}</strong></td>
    <td>${enPill(e.enabled)}</td>
    <td class="mono">${esc(e.input_modalities.join(','))} / ${esc(e.output_modalities.join(','))}</td>
    <td class="mono">${e.context_override ?? 'auto'}</td>
    <td class="mono">${esc(JSON.stringify(e.param_overrides))}</td>
    <td><button class="btn sec sm" data-action="edit-exposure" data-id="${esc(e.id)}">Edit</button>
        <button class="btn danger sm" data-action="del-exposure" data-id="${esc(e.id)}">Delete</button></td></tr>`).join('');
}
document.body.addEventListener('input', (ev) => {
  if (ev.target && ev.target.id === 'expClientFilter') renderExposures();
});
document.body.addEventListener('change', (ev) => {
  if (ev.target && ev.target.id === 'expClientFilter') renderExposures();
});

document.getElementById('btnSaveSettings').addEventListener('click', () => runSafe(async () => {
  const numOr = (id, fallback) => {
    const raw = document.getElementById(id).value.trim();
    const n = raw === '' ? Number(fallback) : Number(raw);
    if (!Number.isFinite(n)) throw new Error(id + ': enter a number');
    return n;
  };
  await api('/api/admin/settings', { method:'POST', body: JSON.stringify({
    global_capture_bodies: document.getElementById('setCapture').checked,
    flush_interval_minutes: numOr('setFlush', lastSettings.flush_interval_minutes),
    archive_after_days: numOr('setArchive', lastSettings.archive_after_days),
    poll_interval_seconds: numOr('setPoll', lastSettings.poll_interval_seconds)
  })});
  await refreshAll();
}, 'Saved telemetry settings'));

document.getElementById('btnChangePw').addEventListener('click', () => runSafe(async () => {
  await api('/api/auth/password', { method:'POST', body: JSON.stringify({
    username: document.getElementById('pwUser').value,
    current_password: document.getElementById('pwCur').value,
    new_password: document.getElementById('pwNew').value
  })});
  document.getElementById('pwCur').value = '';
  document.getElementById('pwNew').value = '';
  toast('Password updated (sessions rotated; sign in again)', true);
  await checkAuth();
}));

document.getElementById('btnAddBackend').addEventListener('click', () => runSafe(async () => {
  await api('/api/admin/backends', { method:'POST', body: JSON.stringify({
    id: document.getElementById('bId').value || null,
    name: document.getElementById('bName').value, kind: document.getElementById('bKind').value,
    base_url: document.getElementById('bUrl').value, api_key: document.getElementById('bKey').value || null,
    clear_api_key: document.getElementById('bClearKey').checked,
    enabled: document.getElementById('bEnabled').checked, manual_voices: csv('bVoices')
  })});
  document.getElementById('bId').value = '';
  document.getElementById('bKey').value = '';
  document.getElementById('bClearKey').checked = false;
  await refreshAll();
}, 'Saved endpoint'));

document.getElementById('btnAddAlias').addEventListener('click', () => runSafe(async () => {
  await api('/api/admin/aliases', { method:'POST', body: JSON.stringify({
    id: document.getElementById('aId').value || '', alias_name: document.getElementById('aName').value,
    backend_id: document.getElementById('aBackend').value, upstream_model: document.getElementById('aUpstream').value,
    modality: document.getElementById('aModality').value,
    default_params: JSON.parse(document.getElementById('aParams').value || '{}'),
    input_modalities: csv('aInMod'), output_modalities: csv('aOutMod'),
    supported_parameters: csv('aSupParams'),
    context_override: document.getElementById('aCtx').value ? parseInt(document.getElementById('aCtx').value, 10) : null,
    enabled: document.getElementById('aEnabled').checked
  })});
  document.getElementById('aId').value = '';
  await refreshAll();
}, 'Saved model alias'));

document.getElementById('btnAddVoice').addEventListener('click', () => runSafe(async () => {
  await api('/api/admin/voice-aliases', { method:'POST', body: JSON.stringify({
    id: document.getElementById('vId').value || '', alias_name: document.getElementById('vAlias').value,
    backend_id: document.getElementById('vBackend').value, upstream_voice: document.getElementById('vUpstream').value,
    upstream_model: document.getElementById('vModel').value || null, enabled: document.getElementById('vEnabled').checked
  })});
  document.getElementById('vId').value = '';
  await refreshAll();
}, 'Saved voice alias'));

document.getElementById('btnAddClient').addEventListener('click', () => runSafe(async () => {
  const descInput = document.getElementById('cDesc');
  const desc = descInput.value.trim();
  const profile = {
    id: document.getElementById('cId').value || '', name: document.getElementById('cName').value,
    allow_all_models: document.getElementById('cAllowAll').checked, capture_bodies: document.getElementById('cCapture').checked,
    default_params: JSON.parse(document.getElementById('cDefaults').value || '{}'),
    enabled: document.getElementById('cEnabled').checked, created_at: ''
  };
  if (desc || descInput.dataset.pristine !== '1') profile.description = desc;
  await api('/api/admin/clients', { method:'POST', body: JSON.stringify(profile) });
  document.getElementById('cId').value = '';
  await refreshAll();
}, 'Saved client profile'));
document.getElementById('cDesc').addEventListener('input', (ev) => delete ev.target.dataset.pristine);

document.getElementById('btnAddExposure').addEventListener('click', () => runSafe(async () => {
  await api('/api/admin/exposures', { method:'POST', body: JSON.stringify({
    id: document.getElementById('eId').value || '', client_id: document.getElementById('eClient').value,
    model_name: document.getElementById('eModel').value,
    backend_id: document.getElementById('eBackend').value.trim() || null,
    upstream_model: document.getElementById('eUpstream').value.trim() || null,
    input_modalities: csv('eInMod'), output_modalities: csv('eOutMod'),
    supported_parameters: csv('eSupParams'),
    context_override: document.getElementById('eCtx').value ? parseInt(document.getElementById('eCtx').value, 10) : null,
    param_overrides: JSON.parse(document.getElementById('eOverrides').value || '{}'),
    enabled: document.getElementById('eEnabled').checked
  })});
  document.getElementById('eId').value = '';
  await refreshAll();
}, 'Saved client exposure'));

document.getElementById('btnCreateClientKey').addEventListener('click', () => runSafe(async () => {
  const clientId = document.getElementById('kClientId').value.trim();
  if (!clientId || clientId === 'client id…') throw new Error('Select a Client Profile for the client key');
  const r = await api('/api/admin/keys', { method:'POST', body: JSON.stringify({
    name: document.getElementById('ckName').value, role: 'client', client_id: clientId
  })});
  document.getElementById('newClientKeyVal').textContent = r.key;
  document.getElementById('newClientKeyBox').classList.remove('hidden');
  document.getElementById('ckName').value = '';
  await refreshAll();
}, 'Generated client API key'));

document.getElementById('btnCreateAdminKey').addEventListener('click', () => runSafe(async () => {
  const r = await api('/api/admin/keys', { method:'POST', body: JSON.stringify({
    name: document.getElementById('akName').value, role: 'admin', client_id: null
  })});
  document.getElementById('newAdminKeyVal').textContent = r.key;
  document.getElementById('newAdminKeyBox').classList.remove('hidden');
  document.getElementById('akName').value = '';
  await refreshAll();
}, 'Generated UEM admin token'));

document.getElementById('btnRefreshLogs').addEventListener('click', () => runSafe(loadLogs));
async function loadLogs() {
  const cf = document.getElementById('logClientFilter').value.trim();
  const r = await api('/api/admin/logs?limit=100' + (cf ? '&client=' + encodeURIComponent(cf) : ''));
  document.getElementById('logsDisabledBanner').classList.toggle('hidden', !!r.logging_enabled);
  document.getElementById('reqLogsTbody').innerHTML = (r.requests || []).map(x => `<tr>
    <td class="muted">${esc(x.ts)}</td><td>${esc(x.client_name)}</td><td class="mono">${esc(x.endpoint)}</td>
    <td class="mono">${esc(x.requested_model)} &rarr; ${esc(x.upstream_model)}</td>
    <td><span class="pill ${x.status < 400 ? 'ok' : 'err'}">${x.status}</span></td>
    <td class="mono">${x.ttft_ms ?? '-'}ms / ${x.total_ms}ms</td>
    <td class="mono">${x.prompt_tokens ?? '-'} / ${x.completion_tokens ?? '-'}</td>
    <td>${x.has_body ? `<button class="btn sec sm" data-action="view-body" data-id="${esc(x.request_id)}">Inspect</button>` : '-'}</td></tr>`).join('');
  document.getElementById('auditLogsTbody').innerHTML = (r.audits || []).map(a => `<tr>
    <td class="muted">${esc(a.ts)}</td><td><span class="pill info">${esc(a.category)}</span></td>
    <td class="mono">${esc(a.actor)}</td><td>${esc(a.message)}</td></tr>`).join('');
}

async function viewBody(rid) {
  const b = await api('/api/admin/logs/' + encodeURIComponent(rid) + '/body');
  document.getElementById('bmRawReq').textContent = b.raw_request;
  document.getElementById('bmRewReq').textContent = b.rewritten_request;
  document.getElementById('bmRawResp').textContent = b.raw_response;
  document.getElementById('bodyModal').classList.remove('hidden');
}

document.getElementById('btnInspStart').addEventListener('click', () => {
  stopInspector();
  sse = new EventSource('/api/admin/inspector/stream');
  document.getElementById('inspStatus').textContent = 'Connecting...';
  sse.onopen = () => {
    document.getElementById('inspStatus').textContent = 'Connected — waiting for captured requests...';
  };
  sse.onerror = () => {
    document.getElementById('inspStatus').textContent = 'Stream disconnected / reconnecting...';
  };
  sse.addEventListener('capture', ev => {
    let c;
    try { c = JSON.parse(ev.data); } catch { return; }
    const list = document.getElementById('liveList');
    const el = document.createElement('div');
    el.className = 'card';
    el.innerHTML = `<div class="row"><strong>${esc(c.client_name)}</strong> <span class="mono">${esc(c.endpoint)}</span>
      <span class="mono">${esc(c.requested_model)} &rarr; ${esc(c.upstream_model)}</span>
      <span class="pill ${c.status < 400 ? 'ok' : 'err'}">${c.status}</span>
      <span class="muted">${c.ttft_ms ?? '-'}ms TTFT / ${c.total_ms}ms total</span></div>
      <div class="grid2"><div><span class="muted">Incoming</span><pre>${esc(c.raw_request)}</pre></div>
      <div><span class="muted">Rewritten</span><pre>${esc(c.rewritten_request)}</pre></div></div>
      <div><span class="muted">Response</span><pre>${esc(c.raw_response)}</pre></div>`;
    list.prepend(el);
    while (list.children.length > MAX_LIVE_ITEMS) {
      list.removeChild(list.lastChild);
    }
  });
});

function stopInspector() {
  if (sse) { sse.close(); sse = null; }
  document.getElementById('inspStatus').textContent = 'Disconnected';
}
document.getElementById('btnInspStop').addEventListener('click', stopInspector);
document.getElementById('btnInspClear').addEventListener('click', () => { document.getElementById('liveList').innerHTML = ''; });

installFkEscape();
checkAuth();
