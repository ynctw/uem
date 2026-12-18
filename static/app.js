let sse = null;
const MAX_LIVE_ITEMS = 100;
const TAB_TITLES = {
  overview: 'Overview',
  inspector: 'Stream Inspector',
  logs: 'Logs & Storage',
  backends: 'Engine Endpoints',
  aliases: 'Model Aliases',
  clients: 'Client Profiles',
  pcm: 'Per-client Modules',
  admin: 'UEM Administration',
};
const cache = {
  backends: [],
  discoveredModels: [],
  discoveredVoices: [],
  aliases: [],
  voices: [],
  clients: [],
  exposures: [],
  keys: [],
  modules: [],
  storage: null,
  status: {},
};
let lastSettings = {};
let authSeq = 0;
let refreshSeq = 0;
let logsSeq = 0;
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

async function withBusy(btn, fn, okMsg) {
  if (!btn || btn.disabled || btn.dataset.busy === '1') return;
  btn.dataset.busy = '1';
  btn.disabled = true;
  try {
    await fn();
    if (okMsg) toast(okMsg, true);
  } catch (e) {
    toast(e.message || String(e), false);
  } finally {
    delete btn.dataset.busy;
    if (btn.id === 'btnFlush') {
      btn.disabled = !cache.status.logging_enabled;
    } else {
      btn.disabled = false;
    }
  }
}

async function copyText(text, btn) {
  try {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      await navigator.clipboard.writeText(text);
    } else {
      const ta = document.createElement('textarea');
      ta.value = text;
      ta.className = 'sr-only';
      document.body.appendChild(ta);
      ta.select();
      document.execCommand('copy');
      ta.remove();
    }
    if (btn) {
      const orig = btn.dataset.origLabel || btn.textContent;
      btn.dataset.origLabel = orig;
      btn.textContent = 'Copied';
      clearTimeout(btn._copyTimer);
      btn._copyTimer = setTimeout(() => { btn.textContent = orig; }, 1800);
    }
  } catch {
    toast('Clipboard copy failed — select and copy manually', false);
  }
}

function armOrConfirm(btn, fn, okMsg) {
  if (btn.dataset.armed === '1') {
    clearTimeout(btn._armTimer);
    delete btn.dataset.armed;
    btn.classList.remove('armed');
    btn.textContent = btn.dataset.origLabel || 'Delete';
    withBusy(btn, fn, okMsg);
    return;
  }
  btn.dataset.origLabel = btn.dataset.origLabel || btn.textContent;
  btn.dataset.armed = '1';
  btn.classList.add('armed');
  btn.textContent = 'Confirm?';
  clearTimeout(btn._armTimer);
  btn._armTimer = setTimeout(() => {
    delete btn.dataset.armed;
    btn.classList.remove('armed');
    btn.textContent = btn.dataset.origLabel || 'Delete';
  }, 3500);
}

let sessionExpiredNotified = false;
function handleSessionExpired() {
  authSeq++;
  clearSessionUi();
  document.getElementById('appView').classList.add('hidden');
  document.getElementById('loginView').classList.remove('hidden');
  if (!sessionExpiredNotified) {
    sessionExpiredNotified = true;
    toast('Session expired — please sign in again', false);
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
  if (!res.ok) {
    if (res.status === 401 && path.startsWith('/api/admin/')) {
      handleSessionExpired();
    }
    throw new Error(data.error || ('HTTP ' + res.status));
  }
  return data;
}

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

const csv = id => document.getElementById(id).value.split(',').map(s => s.trim()).filter(Boolean);
const statusDot = (kind, label) => `<span class="status-dot ${kind}">${esc(label)}</span>`;
const boolDot = (v, onLabel = 'ON', offLabel = 'OFF') => statusDot(v ? 'ok' : 'muted', v ? onLabel : offLabel);

function prettyJson(raw) {
  if (raw == null || raw === '') return '(empty)';
  try {
    return JSON.stringify(JSON.parse(raw), null, 2);
  } catch {
    return String(raw);
  }
}

function backendName(id) {
  if (!id) return '-';
  const b = cache.backends.find(x => x.id === id);
  return b ? b.name : id;
}

function clientName(id) {
  if (!id) return '-';
  const c = cache.clients.find(x => x.id === id);
  return c ? c.name : id;
}

function namedCell(name, rawId) {
  if (!rawId) return '<span class="muted">-</span>';
  return `<span title="${esc(rawId)}">${esc(name)}</span>`;
}

function renderEmptyRow(tbodyId, colspan, message) {
  document.getElementById(tbodyId).innerHTML =
    `<tr class="empty-row"><td class="empty-cell" colspan="${colspan}">${esc(message)}</td></tr>`;
}

// ---- Tab Navigation + URL Hash Sync ----
function switchTab(tab, pushHash = true) {
  if (!TAB_TITLES[tab]) tab = 'overview';
  document.querySelectorAll('#tabs button[data-tab]').forEach(b => {
    const active = b.dataset.tab === tab;
    b.classList.toggle('active', active);
    if (active) b.setAttribute('aria-current', 'page');
    else b.removeAttribute('aria-current');
  });
  document.querySelectorAll('main > section').forEach(s => {
    s.classList.toggle('hidden', s.id !== 'tab-' + tab);
  });
  document.getElementById('viewTitle').textContent = TAB_TITLES[tab];
  if (pushHash && location.hash !== '#' + tab) {
    history.replaceState(null, '', '#' + tab);
  }
  if (tab === 'logs') runSafe(loadLogs);
  if (tab === 'inspector') updateInspectorPrereqs();
}

document.querySelectorAll('#tabs button[data-tab]').forEach(btn => {
  btn.addEventListener('click', () => switchTab(btn.dataset.tab, true));
});

window.addEventListener('hashchange', () => {
  if (document.getElementById('appView').classList.contains('hidden')) return;
  const h = location.hash.replace(/^#/, '');
  if (TAB_TITLES[h]) switchTab(h, false);
});

// ---- Auth ----
function clearSessionUi() {
  refreshSeq++;
  logsSeq++;
  stopInspector();
  document.querySelectorAll('dialog[open]').forEach(d => d.close());
  Object.assign(cache, { status: {}, backends: [], discoveredModels: [], discoveredVoices: [], aliases: [], voices: [], clients: [], exposures: [], keys: [], modules: [], storage: null });
  lastSettings = {};
  serverDefaults = {};
  for (const [boxId, valId] of [['newClientKeyBox', 'newClientKeyVal'], ['newAdminKeyBox', 'newAdminKeyVal']]) {
    const box = document.getElementById(boxId);
    const val = document.getElementById(valId);
    if (val) val.textContent = '';
    if (box) box.classList.add('hidden');
  }
  for (const id of [
    'liveList', 'bmRawReq', 'bmRewReq', 'bmRawResp', 'statusPre', 'actorLabel',
    'owuMsg', 'pcmErrors', 'pcmDirLabel', 'loginErr', 'dlgBodyTitle', 'ovStorageSummary',
    'errBackend', 'errAlias', 'errVoice', 'errClient', 'errExposure',
  ]) {
    const el = document.getElementById(id);
    if (el) el.textContent = '';
  }
  for (const id of ['loadErr', 'inspPrereqBanner', 'logsDisabledBanner', 'pcmErrors']) {
    const el = document.getElementById(id);
    if (el) el.classList.add('hidden');
  }
  document.querySelectorAll('tbody').forEach(tb => { tb.innerHTML = ''; });
  document.querySelectorAll('[data-pcm-card], [data-pcm-empty]').forEach(n => n.remove());
  for (const id of ['owuUrl', 'owuKey', 'owuRatio', 'owuClient', 'setFlush', 'setArchive', 'setPoll', 'pwUser', 'pwCur', 'pwNew', 'bKey', 'stScratchPath', 'stLogPath', 'logClientFilter', 'ckName', 'akName']) {
    const el = document.getElementById(id);
    if (el) {
      el.value = '';
      delete el.dataset.dirty;
    }
  }
  for (const id of ['owuEnabled', 'owuCaps', 'owuClearKey', 'setCapture']) {
    const el = document.getElementById(id);
    if (el) el.checked = false;
  }
  const btnFlush = document.getElementById('btnFlush');
  if (btnFlush) btnFlush.disabled = true;
  if (typeof updateStorageBadges === 'function') updateStorageBadges(false, false, false, null);
  document.querySelectorAll('[data-copy-el], #btnCopyClientKey, #btnCopyAdminKey').forEach(b => {
    if (b._copyTimer) {
      clearTimeout(b._copyTimer);
      b._copyTimer = null;
    }
    if (b.dataset.origLabel) {
      b.textContent = b.dataset.origLabel;
      delete b.dataset.origLabel;
    }
  });
}

async function checkAuth() {
  const seq = ++authSeq;
  try {
    const me = await api('/api/auth/me');
    if (seq !== authSeq) return;
    sessionExpiredNotified = false;
    document.getElementById('actorLabel').textContent = me.actor;
    if (me.username) document.getElementById('pwUser').value = me.username;
    const initialTab = location.hash.replace(/^#/, '');
    await refreshAll();
    if (seq !== authSeq || sessionExpiredNotified) return;
    document.getElementById('loginView').classList.add('hidden');
    document.getElementById('appView').classList.remove('hidden');
    switchTab(TAB_TITLES[initialTab] ? initialTab : 'overview', false);
  } catch {
    if (seq !== authSeq) return;
    clearSessionUi();
    document.getElementById('appView').classList.add('hidden');
    document.getElementById('loginView').classList.remove('hidden');
  }
}

document.getElementById('loginBox').addEventListener('submit', async (ev) => {
  ev.preventDefault();
  const btn = document.getElementById('btnLoginSubmit');
  btn.disabled = true;
  try {
    await api('/api/auth/login', { method: 'POST', body: JSON.stringify({
      username: document.getElementById('loginUser').value,
      password: document.getElementById('loginPass').value
    })});
    document.getElementById('loginErr').textContent = '';
    document.getElementById('loginPass').value = '';
    await checkAuth();
  } catch (e) {
    document.getElementById('loginErr').textContent = e.message;
  } finally {
    btn.disabled = false;
  }
});

// ---- Dialog Helpers ----
function openDialog(id) {
  const dlg = document.getElementById(id);
  if (dlg && !dlg.open) dlg.showModal();
}

function closeDialog(id) {
  const dlg = document.getElementById(id);
  if (dlg && dlg.open) dlg.close();
}

function toggleBackendVoicesField() {
  const isTts = document.getElementById('bKind').value === 'tts';
  document.getElementById('bVoicesField').classList.toggle('hidden', !isTts);
}
document.getElementById('bKind').addEventListener('change', toggleBackendVoicesField);

function openBackendModal(b = null) {
  document.getElementById('errBackend').textContent = '';
  document.getElementById('dlgBackendTitle').textContent = b ? ('Edit Endpoint: ' + b.name) : 'Add Engine Endpoint';
  document.getElementById('btnAddBackend').textContent = b ? 'Update Endpoint' : 'Save Endpoint';
  document.getElementById('bId').value = b ? b.id : '';
  document.getElementById('bName').value = b ? b.name : '';
  document.getElementById('bKind').value = b ? b.kind : 'llamacpp';
  document.getElementById('bUrl').value = b ? b.base_url : '';
  const hasKey = !!(b && b.has_api_key);
  const keyInput = document.getElementById('bKey');
  keyInput.value = '';
  keyInput.placeholder = hasKey ? 'Leave blank to keep existing key' : 'Optional upstream Bearer token';
  document.getElementById('bClearKey').checked = false;
  document.getElementById('bClearKeyField').classList.toggle('hidden', !hasKey);
  document.getElementById('bVoices').value = b ? (b.manual_voices || []).join(',') : '';
  document.getElementById('bEnabled').checked = b ? !!b.enabled : true;
  toggleBackendVoicesField();
  openDialog('dlgBackend');
  document.getElementById('bName').focus();
}

function openAliasModal(a = null, prefill = null) {
  document.getElementById('errAlias').textContent = '';
  document.getElementById('dlgAliasTitle').textContent = a ? ('Edit Alias: ' + a.alias_name) : 'Add Model Alias';
  document.getElementById('btnAddAlias').textContent = a ? 'Update Alias' : 'Save Alias';
  document.getElementById('aId').value = a ? a.id : '';
  document.getElementById('aName').value = a ? a.alias_name : (prefill?.alias_name || '');
  setFkValue(document.getElementById('aBackend'), a ? a.backend_id : (prefill?.backend_id || ''));
  document.getElementById('aUpstream').value = a ? a.upstream_model : (prefill?.upstream_model || '');
  document.getElementById('aModality').value = a ? a.modality : (prefill?.modality || 'text');
  document.getElementById('aCtx').value = a ? (a.context_override ?? '') : '';
  document.getElementById('aInMod').value = a ? (a.input_modalities || []).join(',') : defIn();
  document.getElementById('aOutMod').value = a ? (a.output_modalities || []).join(',') : defOut();
  document.getElementById('aSupParams').value = a ? (a.supported_parameters || []).join(',') : defSup();
  document.getElementById('aParams').value = a ? JSON.stringify(a.default_params || {}, null, 2) : '{}';
  document.getElementById('aEnabled').checked = a ? !!a.enabled : true;
  document.getElementById('dlgAliasAdv').open = !!(a && a.default_params && Object.keys(a.default_params).length);
  openDialog('dlgAlias');
  document.getElementById('aName').focus();
}

function openVoiceModal(v = null) {
  document.getElementById('errVoice').textContent = '';
  document.getElementById('dlgVoiceTitle').textContent = v ? ('Edit Voice Alias: ' + v.alias_name) : 'Add TTS Voice Alias';
  document.getElementById('btnAddVoice').textContent = v ? 'Update Voice Alias' : 'Save Voice Alias';
  document.getElementById('vId').value = v ? v.id : '';
  document.getElementById('vAlias').value = v ? v.alias_name : '';
  setFkValue(document.getElementById('vBackend'), v ? v.backend_id : '');
  document.getElementById('vUpstream').value = v ? v.upstream_voice : '';
  document.getElementById('vModel').value = v ? (v.upstream_model || '') : '';
  document.getElementById('vEnabled').checked = v ? !!v.enabled : true;
  openDialog('dlgVoice');
  document.getElementById('vAlias').focus();
}

function openClientModal(c = null) {
  document.getElementById('errClient').textContent = '';
  document.getElementById('dlgClientTitle').textContent = c ? ('Edit Client: ' + c.name) : 'Add Client Profile';
  document.getElementById('btnAddClient').textContent = c ? 'Update Client' : 'Save Client';
  document.getElementById('cId').value = c ? c.id : '';
  document.getElementById('cName').value = c ? c.name : '';
  const descEl = document.getElementById('cDesc');
  descEl.value = c ? (c.description || '') : '';
  if (c) descEl.dataset.pristine = '1';
  else delete descEl.dataset.pristine;
  document.getElementById('cAllowAll').checked = c ? !!c.allow_all_models : true;
  document.getElementById('cCapture').checked = c ? !!c.capture_bodies : false;
  document.getElementById('cEnabled').checked = c ? !!c.enabled : true;
  document.getElementById('cDefaults').value = c ? JSON.stringify(c.default_params || {}, null, 2) : '{}';
  document.getElementById('dlgClientAdv').open = !!(c && c.default_params && Object.keys(c.default_params).length);
  openDialog('dlgClient');
  document.getElementById('cName').focus();
}

function openExposureModal(e = null) {
  document.getElementById('errExposure').textContent = '';
  document.getElementById('dlgExposureTitle').textContent = e ? ('Edit Exposure: ' + e.model_name) : 'Add Client Model Exposure';
  document.getElementById('btnAddExposure').textContent = e ? 'Update Exposure' : 'Save Exposure';
  document.getElementById('eId').value = e ? e.id : '';
  setFkValue(document.getElementById('eClient'), e ? e.client_id : '');
  document.getElementById('eModel').value = e ? e.model_name : '';
  setFkValue(document.getElementById('eBackend'), e ? (e.backend_id || '') : '');
  document.getElementById('eUpstream').value = e ? (e.upstream_model || '') : '';
  document.getElementById('eCtx').value = e ? (e.context_override ?? '') : '';
  document.getElementById('eInMod').value = e ? (e.input_modalities || []).join(',') : defIn();
  document.getElementById('eOutMod').value = e ? (e.output_modalities || []).join(',') : defOut();
  document.getElementById('eSupParams').value = e ? (e.supported_parameters || []).join(',') : defSup();
  document.getElementById('eOverrides').value = e ? JSON.stringify(e.param_overrides || {}, null, 2) : '{}';
  document.getElementById('eEnabled').checked = e ? !!e.enabled : true;
  document.getElementById('dlgExposureAdv').open = !!(e && e.param_overrides && Object.keys(e.param_overrides).length);
  openDialog('dlgExposure');
  document.getElementById('eModel').focus();
}

document.getElementById('btnOpenAddBackend').addEventListener('click', () => openBackendModal(null));
document.getElementById('btnOpenAddAlias').addEventListener('click', () => openAliasModal(null));
document.getElementById('btnOpenAddVoice').addEventListener('click', () => openVoiceModal(null));
document.getElementById('btnOpenAddClient').addEventListener('click', () => openClientModal(null));
document.getElementById('btnOpenAddExposure').addEventListener('click', () => openExposureModal(null));

// ---- Delegated Click Handler (strict CSP, zero inline onclick) ----
let backdropDownDlg = null;
document.querySelectorAll('dialog').forEach(d => {
  d.addEventListener('cancel', (ev) => {
    const submitBtn = d.querySelector('button[type="submit"]');
    if (submitBtn && submitBtn.disabled) ev.preventDefault();
  });
});
document.body.addEventListener('pointerdown', (ev) => {
  backdropDownDlg = (ev.target && ev.target.tagName === 'DIALOG' && ev.target.open) ? ev.target : null;
});
document.body.addEventListener('click', (ev) => {
  const clickedBackdrop = backdropDownDlg;
  backdropDownDlg = null;
  if (clickedBackdrop && ev.target === clickedBackdrop && clickedBackdrop.open) {
    const submitBtn = clickedBackdrop.querySelector('button[type="submit"]');
    if (!submitBtn || !submitBtn.disabled) clickedBackdrop.close();
    return;
  }
  const closeBtn = ev.target.closest('[data-close-dialog]');
  if (closeBtn) {
    const dlg = document.getElementById(closeBtn.dataset.closeDialog);
    const submitBtn = dlg ? dlg.querySelector('button[type="submit"]') : null;
    if (!submitBtn || !submitBtn.disabled) closeDialog(closeBtn.dataset.closeDialog);
    return;
  }
  const navBtn = ev.target.closest('[data-nav-tab]');
  if (navBtn) {
    switchTab(navBtn.dataset.navTab, true);
    return;
  }
  const copyBtn = ev.target.closest('[data-copy-el]');
  if (copyBtn) {
    const target = document.getElementById(copyBtn.dataset.copyEl);
    if (target) copyText(target.textContent || '', copyBtn);
    return;
  }
  const btn = ev.target.closest('button[data-action]');
  if (!btn) return;
  const act = btn.dataset.action;
  const id = btn.dataset.id;

  if (act === 'del-backend') {
    armOrConfirm(btn, async () => {
      await api('/api/admin/backends/' + encodeURIComponent(id), { method: 'DELETE' });
      await refreshAll();
    }, 'Endpoint deleted');
  } else if (act === 'edit-backend') {
    const b = cache.backends.find(x => x.id === id);
    if (b) openBackendModal(b);
  } else if (act === 'create-alias-from-model') {
    const idx = Number(btn.dataset.idx);
    const m = cache.discoveredModels[idx];
    if (!m) return;
    switchTab('aliases', true);
    openAliasModal(null, {
      alias_name: m.upstream_id,
      backend_id: m.backend_id,
      upstream_model: m.upstream_id,
      modality: m.modality || 'text',
    });
  } else if (act === 'del-alias') {
    armOrConfirm(btn, async () => {
      await api('/api/admin/aliases/' + encodeURIComponent(id), { method: 'DELETE' });
      await refreshAll();
    }, 'Alias deleted');
  } else if (act === 'edit-alias') {
    const a = cache.aliases.find(x => x.id === id);
    if (a) openAliasModal(a);
  } else if (act === 'del-voice') {
    armOrConfirm(btn, async () => {
      await api('/api/admin/voice-aliases/' + encodeURIComponent(id), { method: 'DELETE' });
      await refreshAll();
    }, 'Voice alias deleted');
  } else if (act === 'edit-voice') {
    const v = cache.voices.find(x => x.id === id);
    if (v) openVoiceModal(v);
  } else if (act === 'del-client') {
    armOrConfirm(btn, async () => {
      await api('/api/admin/clients/' + encodeURIComponent(id), { method: 'DELETE' });
      await refreshAll();
    }, 'Client deleted');
  } else if (act === 'edit-client') {
    const c = cache.clients.find(x => x.id === id);
    if (c) openClientModal(c);
  } else if (act === 'del-exposure') {
    armOrConfirm(btn, async () => {
      await api('/api/admin/exposures/' + encodeURIComponent(id), { method: 'DELETE' });
      await refreshAll();
    }, 'Exposure deleted');
  } else if (act === 'edit-exposure') {
    const e = cache.exposures.find(x => x.id === id);
    if (e) openExposureModal(e);
  } else if (act === 'revoke-key') {
    armOrConfirm(btn, async () => {
      await api('/api/admin/keys/' + encodeURIComponent(id), { method: 'DELETE' });
      await refreshAll();
    }, 'Key revoked');
  } else if (act === 'view-body') {
    withBusy(btn, async () => { await viewBody(id); });
  } else if (act === 'save-pcm') {
    withBusy(btn, async () => { await savePcmModule(id); }, 'Saved module settings');
  }
});

// ---- Foreign-Key Selects & Autocomplete Datalists ----
function fkSelects() {
  const backOpts = () => cache.backends.map(b => ({ v: b.id, t: b.name + ' (' + b.kind + ')' }));
  const clientOpts = () => cache.clients.map(c => ({ v: c.id, t: c.name }));
  return [
    { id: 'owuClient', opts: clientOpts, extra: { v: '', t: 'All clients' } },
    { id: 'aBackend', opts: backOpts, placeholder: 'Select engine endpoint…' },
    { id: 'vBackend', opts: backOpts, placeholder: 'Select TTS endpoint…' },
    { id: 'eClient', opts: clientOpts, placeholder: 'Select client profile…' },
    { id: 'eBackend', opts: backOpts, extra: { v: '', t: 'No endpoint pin' } },
    { id: 'expClientFilter', opts: clientOpts, extra: { v: '', t: 'All clients' } },
    { id: 'kClientId', opts: clientOpts, placeholder: 'Select client profile…' },
  ];
}

function setFkValue(sel, value) {
  if (!sel) return;
  sel.querySelectorAll('option[data-custom="1"]').forEach(o => o.remove());
  const v = value || '';
  if (v && ![...sel.options].some(o => o.value === v)) {
    const opt = document.createElement('option');
    opt.value = v;
    opt.textContent = 'Custom ID: ' + v;
    opt.dataset.custom = '1';
    sel.appendChild(opt);
  }
  sel.value = v;
  if (!v && sel.options.length && sel.options[0].disabled) {
    sel.selectedIndex = 0;
  }
}

function renderFkSelects() {
  for (const s of fkSelects()) {
    const el = document.getElementById(s.id);
    if (!el) continue;
    const cur = el.value;
    const prevCustom = cur ? el.querySelector('option[data-custom="1"]') : null;
    const wasCustomSelected = !!(prevCustom && prevCustom.value === cur);
    const opts = s.opts();
    el.innerHTML = '';
    if (s.extra) {
      const o = document.createElement('option');
      o.value = s.extra.v;
      o.textContent = s.extra.t;
      el.appendChild(o);
    } else if (s.placeholder) {
      const o = document.createElement('option');
      o.value = '';
      o.textContent = s.placeholder;
      o.disabled = true;
      o.selected = true;
      el.appendChild(o);
    }
    for (const o of opts) {
      const opt = document.createElement('option');
      opt.value = o.v;
      opt.textContent = o.t;
      el.appendChild(opt);
    }
    if (cur && opts.some(o => o.v === cur)) {
      el.value = cur;
    } else if (wasCustomSelected && el.closest('dialog[open]')) {
      setFkValue(el, cur);
    } else if (s.extra) {
      el.value = s.extra.v;
    } else {
      el.selectedIndex = 0;
    }
  }
}

function renderDatalists() {
  const modelIds = new Set();
  cache.discoveredModels.forEach(m => { if (m.upstream_id) modelIds.add(m.upstream_id); });
  cache.aliases.forEach(a => { if (a.alias_name) modelIds.add(a.alias_name); });
  document.getElementById('dlModels').innerHTML = [...modelIds]
    .sort()
    .map(m => `<option value="${esc(m)}"></option>`).join('');

  const voiceIds = new Set();
  cache.discoveredVoices.forEach(v => { if (v.upstream_voice) voiceIds.add(v.upstream_voice); });
  cache.backends.forEach(b => (b.manual_voices || []).forEach(v => voiceIds.add(v)));
  document.getElementById('dlVoices').innerHTML = [...voiceIds]
    .sort()
    .map(v => `<option value="${esc(v)}"></option>`).join('');
}

async function loadPanel(name, promise, fallback) {
  try {
    return { name, data: await promise, error: '' };
  } catch (e) {
    return { name, data: fallback, error: e.message || String(e) };
  }
}

function panelErrors(list) {
  const bad = list.filter(l => l.error);
  return bad.length ? 'Failed to load: ' + bad.map(l => l.name + ' (' + l.error + ')').join('; ') : '';
}

// ---- Per-client Modules (Unified Grid) ----
function renderPcmModules(modData) {
  document.getElementById('pcmDirLabel').textContent = modData.modules_dir || '/data/modules';
  const errs = modData.errors || [];
  const errEl = document.getElementById('pcmErrors');
  if (errs.length) {
    errEl.innerHTML = '<div>' + errs.map(e => `<div class="mono">${esc(e.file_name)}: ${esc(e.error)}</div>`).join('') + '</div>';
    errEl.classList.remove('hidden');
  } else {
    errEl.innerHTML = '';
    errEl.classList.add('hidden');
  }

  const all = modData.modules || [];
  cache.modules = all;

  const owuOverride = all.find(m => m.manifest && m.manifest.builtin === 'owu');
  document.getElementById('owuCardTitle').textContent = owuOverride ? owuOverride.manifest.name : 'Open WebUI Sync';
  document.getElementById('owuCardDesc').textContent = (owuOverride && owuOverride.manifest.description)
    ? owuOverride.manifest.description
    : 'Syncs live model context lengths and capabilities into Open WebUI.';

  const grid = document.getElementById('pcmGrid');
  grid.querySelectorAll('[data-pcm-card], [data-pcm-empty]').forEach(n => n.remove());

  const customMods = all.filter(m => !(m.manifest && m.manifest.builtin === 'owu'));
  if (!customMods.length) {
    const empty = document.createElement('div');
    empty.className = 'card';
    empty.dataset.pcmEmpty = '1';
    empty.innerHTML = `<div class="card-head"><h2>Custom Client Modules</h2><span class="tag">0 loaded</span></div>
      <div class="muted">No custom JSON module manifests found in <span class="mono">${esc(modData.modules_dir || '/data/modules')}</span>. Drop a <span class="mono">.json</span> manifest there and click <strong>Refresh Modules</strong>.</div>`;
    grid.appendChild(empty);
    return;
  }

  for (const item of customMods) {
    const m = item.manifest;
    const vals = item.values || {};
    const secrets = new Set(item.has_secrets || []);
    const tags = (m.tags || []).map(t => `<span class="tag">${esc(t)}</span>`).join(' ');
    const fieldsHtml = (m.fields || []).map(f => {
      const fid = `pcm:${esc(m.id)}:${esc(f.key)}`;
      const cur = vals[f.key];
      const desc = f.description ? `<span class="field-hint">${esc(f.description)}</span>` : '';
      if (f.type === 'boolean') {
        return `<div class="pcm-field"><label class="check-label"><input type="checkbox" data-pcm-mod="${esc(m.id)}" data-pcm-key="${esc(f.key)}" data-pcm-type="boolean" ${cur ? 'checked' : ''} /> ${esc(f.label)}</label>${desc}</div>`;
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
          <div class="row">
            <input id="${fid}" type="password" class="grow" placeholder="${esc(ph)}" data-pcm-mod="${esc(m.id)}" data-pcm-key="${esc(f.key)}" data-pcm-type="password" />
            <label class="check-label"><input type="checkbox" data-pcm-clear-mod="${esc(m.id)}" data-pcm-clear-key="${esc(f.key)}" /> Clear</label>
          </div>${desc}</div>`;
      }
      const itype = f.type === 'number' ? 'number' : 'text';
      const stepAttr = f.type === 'number' ? ' step="any"' : '';
      return `<div class="pcm-field"><label for="${fid}">${esc(f.label)}</label><input id="${fid}" type="${itype}"${stepAttr} value="${esc(cur ?? '')}" placeholder="${esc(f.placeholder || '')}" data-pcm-mod="${esc(m.id)}" data-pcm-key="${esc(f.key)}" data-pcm-type="${esc(f.type)}" />${desc}</div>`;
    }).join('');
    const notesHtml = m.notes ? `<div class="field-hint">${esc(m.notes)}</div>` : '';
    const clientBadge = m.client_id ? `<span class="tag info">client: ${esc(clientName(m.client_id))}</span>` : '';
    const card = document.createElement('div');
    card.className = 'card';
    card.dataset.pcmCard = m.id;
    card.innerHTML = `<div class="card-head">
        <h2>${esc(m.name)}</h2>
        <div class="card-head-tools">${boolDot(m.enabled)} ${clientBadge} ${tags}</div>
      </div>
      <div class="card-subtitle">${esc(m.description || '')} <span class="mono">(${esc(item.file_name)})</span></div>
      ${fieldsHtml || '<div class="muted">No configurable fields defined in manifest.</div>'}
      ${(m.fields && m.fields.length) ? `<div class="row"><button class="btn" data-action="save-pcm" data-id="${esc(m.id)}">Save ${esc(m.name)}</button></div>` : ''}
      ${notesHtml}`;
    grid.appendChild(card);
  }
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
      if (raw === '') clear_fields.push(key);
      else {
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
    if (el.checked) {
      const k = el.dataset.pcmClearKey;
      clear_fields.push(k);
      delete values[k];
    }
  });
  await api('/api/admin/modules/' + encodeURIComponent(modId) + '/settings', {
    method: 'POST',
    body: JSON.stringify({ values, clear_fields })
  });
  await refreshAll();
}

// ---- Storage Verification UI (UEM Administration) ----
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
    meta.className = 'ok-text mono';
    meta.textContent = 'Active: scratch=' + st.active_paths.scratch_dir + ' | logs=' + st.active_paths.log_dir;
  } else if (st && st.logging_enabled && !st.active_logging_enabled) {
    meta.className = 'warn-text';
    meta.textContent = 'Paused: logging was enabled in config, but network mount was unavailable on boot. Re-test both paths and Apply.';
  } else if (!both) {
    meta.className = 'muted';
    meta.textContent = 'Test both network locations green to unlock the logging checkbox.';
  } else {
    meta.className = 'muted';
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

// ---- Inspector Prerequisite Banner ----
function updateInspectorPrereqs() {
  const banner = document.getElementById('inspPrereqBanner');
  const txt = document.getElementById('inspPrereqText');
  const loggingOn = !!cache.status.logging_enabled;
  const globalCap = !!(lastSettings && lastSettings.global_capture_bodies);
  const anyClientCap = cache.clients.some(c => c.enabled && c.capture_bodies);
  const issues = [];
  if (!loggingOn) issues.push('Logging & Scratch is disabled in UEM Administration');
  if (!globalCap && !anyClientCap) issues.push('Capture Bodies is OFF globally and on all Client Profiles');
  if (issues.length) {
    txt.textContent = ' ' + issues.join('; ') + '.';
    banner.classList.remove('hidden');
  } else {
    banner.classList.add('hidden');
  }
}

// ---- Main Refresh ----
async function refreshAll() {
  const seq = ++refreshSeq;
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
  if (seq !== refreshSeq) return;
  if (!st.error) cache.status = st.data || {};
  if (!bk.error) {
    cache.backends = bk.data.backends || [];
    cache.discoveredModels = bk.data.discovered_models || [];
    cache.discoveredVoices = bk.data.discovered_voices || [];
  }
  if (!al.error) cache.aliases = al.data.aliases || [];
  if (!va.error) cache.voices = va.data.voice_aliases || [];
  if (!cl.error) {
    cache.clients = cl.data.clients || [];
    cache.exposures = cl.data.exposures || [];
  }
  if (!ks.error) cache.keys = ks.data.keys || [];

  const loadErr = panelErrors([st, bk, al, va, cl, ks, md, sg]);
  const banner = document.getElementById('loadErr');
  banner.textContent = loadErr;
  banner.classList.toggle('hidden', !loadErr);

  renderFkSelects();
  renderDatalists();

  const statusObj = cache.status || {};
  const healthyCount = statusObj.healthy_backends_count ?? 0;
  const totalBackends = statusObj.backends_count ?? 0;
  const discModelsCount = statusObj.discovered_models_count ?? 0;
  const aliasesCount = statusObj.aliases_count ?? 0;
  const voiceAliasesCount = statusObj.voice_aliases_count ?? 0;
  const clientsCount = statusObj.clients_count ?? 0;
  const modulesCount = statusObj.modules_count ?? 0;
  const clientKeys = cache.keys.filter(k => k.role === 'client');
  const adminKeys = cache.keys.filter(k => k.role === 'admin');
  const owu = statusObj.owu || {};

  // Topbar live telemetry
  const hdrB = document.getElementById('hdrBackends');
  hdrB.className = 'status-dot num ' + (totalBackends === 0 ? 'muted' : (healthyCount === totalBackends ? 'ok' : (healthyCount > 0 ? 'warn' : 'err')));
  hdrB.textContent = `Endpoints ${healthyCount}/${totalBackends}`;
  const hdrL = document.getElementById('hdrLogging');
  hdrL.className = 'pill ' + (statusObj.logging_enabled ? 'ok' : 'warn');
  hdrL.textContent = statusObj.logging_enabled ? 'Logs ON' : 'Logs OFF';

  // Overview 4-card KPI strip
  document.getElementById('kpiBackends').textContent = `${healthyCount} / ${totalBackends}`;
  document.getElementById('kpiBackendsSub').textContent = `${healthyCount} healthy of ${totalBackends} configured`;
  document.getElementById('kpiAliases').textContent = String(aliasesCount);
  document.getElementById('kpiAliasesSub').textContent = `${discModelsCount} discovered models · ${voiceAliasesCount} voice aliases`;
  document.getElementById('kpiClients').textContent = String(clientsCount);
  document.getElementById('kpiClientsSub').textContent = `${clientKeys.length} client keys · ${modulesCount} custom modules`;
  document.getElementById('kpiLogging').innerHTML = statusObj.logging_enabled
    ? statusDot('ok', 'ENABLED')
    : statusDot('warn', 'DISABLED');
  document.getElementById('kpiLoggingSub').textContent = `OWU Auto-Sync: ${owu.enabled ? 'ON' : 'OFF'}`;

  // Overview Routing Pipeline Health table
  const ovStorage = document.getElementById('ovStorageSummary');
  const sgObj = (!sg.error && sg.data) ? sg.data : cache.storage;
  if (sgObj && sgObj.active_logging_enabled && sgObj.active_paths) {
    ovStorage.textContent = `Scratch: ${sgObj.active_paths.scratch_dir}`;
  } else if (sg.error && !sgObj) {
    ovStorage.textContent = 'Storage: unavailable';
  } else {
    ovStorage.textContent = 'Storage: logging disabled';
  }

  if (!cache.backends.length) {
    renderEmptyRow('ovBackendsTbody', 6, 'No engine endpoints configured yet. Add one under Engine Endpoints to start routing.');
  } else {
    const modelCounts = new Map();
    cache.discoveredModels.forEach(m => modelCounts.set(m.backend_id, (modelCounts.get(m.backend_id) || 0) + 1));
    const voiceCounts = new Map();
    cache.discoveredVoices.forEach(v => voiceCounts.set(v.backend_id, (voiceCounts.get(v.backend_id) || 0) + 1));
    document.getElementById('ovBackendsTbody').innerHTML = cache.backends.map(b => `<tr>
      <td><strong>${esc(b.name)}</strong></td>
      <td><span class="tag info">${esc(b.kind)}</span></td>
      <td class="mono">${esc(b.base_url)}</td>
      <td>${!b.enabled ? statusDot('muted', 'DISABLED') : (b.healthy ? statusDot('ok', 'UP') : statusDot('err', 'DOWN'))} <span class="muted">${esc(b.last_error || '')}</span></td>
      <td class="td-right mono num">${modelCounts.get(b.id) || 0}</td>
      <td class="td-right mono num">${voiceCounts.get(b.id) || 0}</td>
    </tr>`).join('');
  }

  document.getElementById('statusPre').textContent =
    (st.error ? 'Status fetch failed: ' + st.error + '\n\n' : '') + JSON.stringify(cache.status || {}, null, 2);

  if (!st.error) {
    const sett = st.data.settings || {};
    lastSettings = sett;
    if (st.data.defaults) serverDefaults = st.data.defaults;

    document.getElementById('owuEnabled').checked = !!owu.enabled;
    document.getElementById('owuCaps').checked = !!owu.sync_capabilities;
    document.getElementById('owuClearKey').checked = false;
    document.getElementById('owuUrl').value = owu.base_url || '';
    document.getElementById('owuKey').value = '';
    document.getElementById('owuKey').placeholder = owu.has_api_key ? 'Stored (leave blank to keep)' : 'OWU API Key (sk-...)';
    document.getElementById('owuRatio').value = owu.compact_ratio || 1.0;
    setFkValue(document.getElementById('owuClient'), owu.client_id || '');
    document.getElementById('owuMsg').textContent = owu.last_sync_status
      ? ('Last sync: ' + owu.last_sync_status + (owu.last_sync_at ? ' (' + owu.last_sync_at + ')' : ''))
      : '';

    document.getElementById('setCapture').checked = !!sett.global_capture_bodies;
    document.getElementById('setFlush').value = sett.flush_interval_minutes ?? '';
    document.getElementById('setArchive').value = sett.archive_after_days ?? '';
    document.getElementById('setPoll').value = sett.poll_interval_seconds ?? '';

    document.getElementById('logsDisabledBanner').classList.toggle('hidden', !!st.data.logging_enabled);
    document.getElementById('btnFlush').disabled = !st.data.logging_enabled;
  }

  if (!md.error) renderPcmModules(md.data || {});
  if (!sg.error && sg.data) renderStorageState(sg.data);
  updateInspectorPrereqs();

  // Engine Endpoints table
  if (!cache.backends.length) {
    renderEmptyRow('backendsTbody', 6, 'No engine endpoints configured. Click "+ Add Endpoint" to register llama.cpp, Basalt, vLLM, SGLang, or TTS.');
  } else {
    document.getElementById('backendsTbody').innerHTML = cache.backends.map(b => `<tr>
      <td><strong title="${esc(b.id)}">${esc(b.name)}</strong></td>
      <td><span class="tag info">${esc(b.kind)}</span></td>
      <td class="mono">${esc(b.base_url)}</td>
      <td>${boolDot(b.enabled)}</td>
      <td>${b.healthy ? statusDot('ok', 'UP') : statusDot('err', 'DOWN')} <span class="muted">${esc(b.last_error || '')}</span></td>
      <td><div class="actions-cell">
        <button class="btn sec sm" data-action="edit-backend" data-id="${esc(b.id)}">Edit</button>
        <button class="btn danger sm" data-action="del-backend" data-id="${esc(b.id)}">Delete</button>
      </div></td>
    </tr>`).join('');
  }

  // Discovered Models
  if (!cache.discoveredModels.length) {
    renderEmptyRow('discModelsTbody', 5, 'No models discovered yet. Add an endpoint and click "Poll Endpoints".');
  } else {
    document.getElementById('discModelsTbody').innerHTML = cache.discoveredModels.map((m, idx) => `<tr>
      <td class="mono">${esc(m.upstream_id)}</td>
      <td><span class="tag">${esc(m.modality)}</span></td>
      <td class="td-right mono num">${esc(m.context_length ?? '-')}</td>
      <td>${namedCell(backendName(m.backend_id), m.backend_id)}</td>
      <td><div class="actions-cell">
        <button class="btn sec sm" data-action="create-alias-from-model" data-idx="${idx}">+ Alias</button>
      </div></td>
    </tr>`).join('');
  }

  // Discovered Voices
  if (!cache.discoveredVoices.length) {
    renderEmptyRow('discVoicesTbody', 3, 'No TTS voices discovered.');
  } else {
    document.getElementById('discVoicesTbody').innerHTML = cache.discoveredVoices.map(v => `<tr>
      <td class="mono">${esc(v.upstream_voice)}</td>
      <td>${namedCell(backendName(v.backend_id), v.backend_id)}</td>
      <td class="muted num">${esc(v.updated_at)}</td>
    </tr>`).join('');
  }

  // Model Aliases
  if (!cache.aliases.length) {
    renderEmptyRow('aliasesTbody', 8, 'No model aliases configured. Click "+ Add Alias" or use "+ Alias" on a discovered model.');
  } else {
    document.getElementById('aliasesTbody').innerHTML = cache.aliases.map(a => `<tr>
      <td class="mono"><strong>${esc(a.alias_name)}</strong></td>
      <td>${namedCell(backendName(a.backend_id), a.backend_id)}</td>
      <td class="mono">${esc(a.upstream_model)}</td>
      <td><span class="tag">${esc(a.modality)}</span></td>
      <td>${boolDot(a.enabled)}</td>
      <td class="td-right mono num">${esc(a.context_override ?? 'auto')}</td>
      <td class="mono muted">${esc(JSON.stringify(a.default_params))}</td>
      <td><div class="actions-cell">
        <button class="btn sec sm" data-action="edit-alias" data-id="${esc(a.id)}">Edit</button>
        <button class="btn danger sm" data-action="del-alias" data-id="${esc(a.id)}">Delete</button>
      </div></td>
    </tr>`).join('');
  }

  // TTS Voice Aliases
  if (!cache.voices.length) {
    renderEmptyRow('voicesTbody', 6, 'No voice aliases configured.');
  } else {
    document.getElementById('voicesTbody').innerHTML = cache.voices.map(v => `<tr>
      <td class="mono"><strong>${esc(v.alias_name)}</strong></td>
      <td class="mono">${esc(v.upstream_voice)}</td>
      <td class="mono">${esc(v.upstream_model || '-')}</td>
      <td>${boolDot(v.enabled)}</td>
      <td>${namedCell(backendName(v.backend_id), v.backend_id)}</td>
      <td><div class="actions-cell">
        <button class="btn sec sm" data-action="edit-voice" data-id="${esc(v.id)}">Edit</button>
        <button class="btn danger sm" data-action="del-voice" data-id="${esc(v.id)}">Delete</button>
      </div></td>
    </tr>`).join('');
  }

  // Client Profiles
  if (!cache.clients.length) {
    renderEmptyRow('clientsTbody', 7, 'No client profiles configured. Click "+ Add Client" to create one (e.g. owu, cursor).');
  } else {
    document.getElementById('clientsTbody').innerHTML = cache.clients.map(c => `<tr>
      <td><strong title="${esc(c.id)}">${esc(c.name)}</strong></td>
      <td class="muted">${esc(c.description || '-')}</td>
      <td>${boolDot(c.enabled)}</td>
      <td>${boolDot(c.allow_all_models, 'All', 'Scoped')}</td>
      <td>${boolDot(c.capture_bodies)}</td>
      <td class="mono muted">${esc(JSON.stringify(c.default_params))}</td>
      <td><div class="actions-cell">
        <button class="btn sec sm" data-action="edit-client" data-id="${esc(c.id)}">Edit</button>
        <button class="btn danger sm" data-action="del-client" data-id="${esc(c.id)}">Delete</button>
      </div></td>
    </tr>`).join('');
  }

  renderExposures();

  // Client Keys
  if (!clientKeys.length) {
    renderEmptyRow('clientKeysTbody', 5, 'No client API keys minted yet.');
  } else {
    document.getElementById('clientKeysTbody').innerHTML = clientKeys.map(k => `<tr>
      <td>${esc(k.name)}</td>
      <td class="mono">${esc(k.key_prefix)}…</td>
      <td>${namedCell(clientName(k.client_id), k.client_id)}</td>
      <td class="muted num">${esc(k.last_used_at || 'never')}</td>
      <td><div class="actions-cell">
        <button class="btn danger sm" data-action="revoke-key" data-id="${esc(k.id)}">Revoke</button>
      </div></td>
    </tr>`).join('');
  }

  // Admin Keys
  if (!adminKeys.length) {
    renderEmptyRow('adminKeysTbody', 4, 'No management bearer tokens minted yet.');
  } else {
    document.getElementById('adminKeysTbody').innerHTML = adminKeys.map(k => `<tr>
      <td>${esc(k.name)}</td>
      <td class="mono">${esc(k.key_prefix)}…</td>
      <td class="muted num">${esc(k.last_used_at || 'never')}</td>
      <td><div class="actions-cell">
        <button class="btn danger sm" data-action="revoke-key" data-id="${esc(k.id)}">Revoke</button>
      </div></td>
    </tr>`).join('');
  }
}

function renderExposures() {
  const cf = (document.getElementById('expClientFilter')?.value || '').trim();
  const rows = cf ? cache.exposures.filter(e => e.client_id === cf) : cache.exposures;
  if (!rows.length) {
    renderEmptyRow('exposuresTbody', 7, cf ? 'No exposures for the selected client profile.' : 'No per-client exposures configured.');
    return;
  }
  document.getElementById('exposuresTbody').innerHTML = rows.map(e => `<tr>
    <td>${namedCell(clientName(e.client_id), e.client_id)}</td>
    <td class="mono"><strong>${esc(e.model_name)}</strong></td>
    <td>${boolDot(e.enabled)}</td>
    <td class="mono">${esc(e.input_modalities.join(','))} / ${esc(e.output_modalities.join(','))}</td>
    <td class="td-right mono num">${esc(e.context_override ?? 'auto')}</td>
    <td class="mono muted">${esc(JSON.stringify(e.param_overrides))}</td>
    <td><div class="actions-cell">
      <button class="btn sec sm" data-action="edit-exposure" data-id="${esc(e.id)}">Edit</button>
      <button class="btn danger sm" data-action="del-exposure" data-id="${esc(e.id)}">Delete</button>
    </div></td>
  </tr>`).join('');
}

document.getElementById('expClientFilter').addEventListener('change', renderExposures);

// ---- Topbar & Standalone Action Buttons ----
document.getElementById('btnLogout').addEventListener('click', (ev) => withBusy(ev.currentTarget, async () => {
  await api('/api/auth/logout', { method: 'POST' });
  clearSessionUi();
  await checkAuth();
}));

document.getElementById('btnPoll').addEventListener('click', (ev) => withBusy(ev.currentTarget, async () => {
  const r = await api('/api/admin/poll', { method: 'POST' });
  await refreshAll();
  if (r.owu_sync_error) toast('Polled endpoints, but OWU sync failed: ' + r.owu_sync_error, false);
  else toast('Polled all endpoints', true);
}));

document.getElementById('btnFlush').addEventListener('click', (ev) => withBusy(ev.currentTarget, async () => {
  const r = await api('/api/admin/flush', { method: 'POST' });
  toast('Flushed ' + r.flushed_requests + ' reqs, archived ' + r.archived_files + ' files', true);
}));

document.getElementById('btnRefreshModules').addEventListener('click', (ev) => withBusy(ev.currentTarget, async () => {
  const r = await api('/api/admin/modules/refresh', { method: 'POST' });
  renderPcmModules(r);
  await refreshAll();
  const nErr = (r.errors || []).length;
  toast('Refreshed modules (' + (r.modules || []).length + ' loaded' + (nErr ? ', ' + nErr + ' errors' : '') + ')', nErr === 0);
}));

document.getElementById('btnTestScratch').addEventListener('click', (ev) => withBusy(ev.currentTarget, async () => {
  const input = document.getElementById('stScratchPath');
  const path = input.value.trim();
  const r = await api('/api/admin/storage/test', {
    method: 'POST',
    body: JSON.stringify({ target: 'scratch', path })
  });
  const testedPath = r.path || path;
  if (input.value.trim() === path) {
    if (r.storage && r.storage.scratch_path === testedPath) {
      delete input.dataset.dirty;
    } else {
      input.value = testedPath;
      input.dataset.dirty = '1';
    }
  }
  if (r.storage) renderStorageState(r.storage);
  toast('Scratch verified (' + r.fs_type + ' -> ' + r.resolved_path + ')', true);
}));

document.getElementById('btnTestLogs').addEventListener('click', (ev) => withBusy(ev.currentTarget, async () => {
  const input = document.getElementById('stLogPath');
  const path = input.value.trim();
  const r = await api('/api/admin/storage/test', {
    method: 'POST',
    body: JSON.stringify({ target: 'logs', path })
  });
  const testedPath = r.path || path;
  if (input.value.trim() === path) {
    if (r.storage && r.storage.log_path === testedPath) {
      delete input.dataset.dirty;
    } else {
      input.value = testedPath;
      input.dataset.dirty = '1';
    }
  }
  if (r.storage) renderStorageState(r.storage);
  toast('Log storage verified (' + r.fs_type + ' -> ' + r.resolved_path + ')', true);
}));

document.getElementById('btnSaveStorage').addEventListener('click', (ev) => withBusy(ev.currentTarget, async () => {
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

document.getElementById('btnSaveOwu').addEventListener('click', (ev) => withBusy(ev.currentTarget, async () => {
  await api('/api/admin/owu', { method: 'POST', body: JSON.stringify({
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

document.getElementById('btnSyncOwu').addEventListener('click', (ev) => withBusy(ev.currentTarget, async () => {
  const r = await api('/api/admin/owu/sync', { method: 'POST' });
  await refreshAll();
  toast(r.message, true);
}));

function parseIntRange(id, label, min, max) {
  const raw = document.getElementById(id).value.trim();
  if (raw === '') {
    throw new Error(label + ' must be a whole number between ' + min + ' and ' + max);
  }
  const n = Number(raw);
  if (!Number.isInteger(n) || n < min || n > max) {
    throw new Error(label + ' must be a whole number between ' + min + ' and ' + max);
  }
  return n;
}

async function saveSettingsScope(scope) {
  if (!lastSettings || !Object.keys(lastSettings).length) {
    throw new Error('Current settings have not loaded yet — click Poll / refresh first');
  }
  const base = {
    global_capture_bodies: !!lastSettings.global_capture_bodies,
    flush_interval_minutes: Number(lastSettings.flush_interval_minutes),
    archive_after_days: Number(lastSettings.archive_after_days),
    poll_interval_seconds: Number(lastSettings.poll_interval_seconds),
  };
  if (scope === 'poll') {
    base.poll_interval_seconds = parseIntRange('setPoll', 'Poll Interval (sec)', 5, 86400);
  } else {
    base.global_capture_bodies = document.getElementById('setCapture').checked;
    base.flush_interval_minutes = parseIntRange('setFlush', 'Flush Interval (min)', 1, 43200);
    base.archive_after_days = parseIntRange('setArchive', 'Archive Retention (days)', 1, 3650);
  }
  await api('/api/admin/settings', { method: 'POST', body: JSON.stringify(base) });
  await refreshAll();
}

document.getElementById('btnSaveSettings').addEventListener('click', (ev) =>
  withBusy(ev.currentTarget, () => saveSettingsScope('logs'), 'Saved telemetry settings'));
document.getElementById('btnSavePoll').addEventListener('click', (ev) =>
  withBusy(ev.currentTarget, () => saveSettingsScope('poll'), 'Saved poll interval'));

document.getElementById('formChangePw').addEventListener('submit', (ev) => {
  ev.preventDefault();
  withBusy(document.getElementById('btnChangePw'), async () => {
    await api('/api/auth/password', { method: 'POST', body: JSON.stringify({
      username: document.getElementById('pwUser').value,
      current_password: document.getElementById('pwCur').value,
      new_password: document.getElementById('pwNew').value
    })});
    document.getElementById('pwCur').value = '';
    document.getElementById('pwNew').value = '';
    toast('Password updated (sessions rotated; sign in again)', true);
    await checkAuth();
  });
});

// ---- Dialog Form Submissions ----
function parseJsonField(elId, label) {
  const raw = document.getElementById(elId).value.trim();
  try {
    return JSON.parse(raw || '{}');
  } catch (e) {
    throw new Error(label + ': invalid JSON (' + e.message + ')');
  }
}

document.getElementById('formBackend').addEventListener('submit', async (ev) => {
  ev.preventDefault();
  const btn = document.getElementById('btnAddBackend');
  if (btn.disabled) return;
  const dlg = document.getElementById('dlgBackend');
  const errEl = document.getElementById('errBackend');
  errEl.textContent = '';
  btn.disabled = true;
  try {
    await api('/api/admin/backends', { method: 'POST', body: JSON.stringify({
      id: document.getElementById('bId').value || null,
      name: document.getElementById('bName').value.trim(),
      kind: document.getElementById('bKind').value,
      base_url: document.getElementById('bUrl').value.trim(),
      api_key: document.getElementById('bKey').value || null,
      clear_api_key: document.getElementById('bClearKey').checked,
      enabled: document.getElementById('bEnabled').checked,
      manual_voices: csv('bVoices')
    })});
    closeDialog('dlgBackend');
    await refreshAll();
    toast('Saved endpoint', true);
  } catch (e) {
    const msg = e.message || String(e);
    errEl.textContent = msg;
    if (!dlg.open) toast(msg, false);
  } finally {
    btn.disabled = false;
  }
});

document.getElementById('formAlias').addEventListener('submit', async (ev) => {
  ev.preventDefault();
  const btn = document.getElementById('btnAddAlias');
  if (btn.disabled) return;
  const dlg = document.getElementById('dlgAlias');
  const errEl = document.getElementById('errAlias');
  errEl.textContent = '';
  btn.disabled = true;
  try {
    const backendId = document.getElementById('aBackend').value.trim();
    if (!backendId) throw new Error('Select an Engine Endpoint');
    const defaultParams = parseJsonField('aParams', 'Default Params JSON');
    await api('/api/admin/aliases', { method: 'POST', body: JSON.stringify({
      id: document.getElementById('aId').value || '',
      alias_name: document.getElementById('aName').value.trim(),
      backend_id: backendId,
      upstream_model: document.getElementById('aUpstream').value.trim(),
      modality: document.getElementById('aModality').value,
      default_params: defaultParams,
      input_modalities: csv('aInMod'),
      output_modalities: csv('aOutMod'),
      supported_parameters: csv('aSupParams'),
      context_override: document.getElementById('aCtx').value ? parseInt(document.getElementById('aCtx').value, 10) : null,
      enabled: document.getElementById('aEnabled').checked
    })});
    closeDialog('dlgAlias');
    await refreshAll();
    toast('Saved model alias', true);
  } catch (e) {
    const msg = e.message || String(e);
    errEl.textContent = msg;
    if (!dlg.open) toast(msg, false);
  } finally {
    btn.disabled = false;
  }
});

document.getElementById('formVoice').addEventListener('submit', async (ev) => {
  ev.preventDefault();
  const btn = document.getElementById('btnAddVoice');
  if (btn.disabled) return;
  const dlg = document.getElementById('dlgVoice');
  const errEl = document.getElementById('errVoice');
  errEl.textContent = '';
  btn.disabled = true;
  try {
    const backendId = document.getElementById('vBackend').value.trim();
    if (!backendId) throw new Error('Select a TTS Engine Endpoint');
    await api('/api/admin/voice-aliases', { method: 'POST', body: JSON.stringify({
      id: document.getElementById('vId').value || '',
      alias_name: document.getElementById('vAlias').value.trim(),
      backend_id: backendId,
      upstream_voice: document.getElementById('vUpstream').value.trim(),
      upstream_model: document.getElementById('vModel').value.trim() || null,
      enabled: document.getElementById('vEnabled').checked
    })});
    closeDialog('dlgVoice');
    await refreshAll();
    toast('Saved voice alias', true);
  } catch (e) {
    const msg = e.message || String(e);
    errEl.textContent = msg;
    if (!dlg.open) toast(msg, false);
  } finally {
    btn.disabled = false;
  }
});

document.getElementById('cDesc').addEventListener('input', (ev) => delete ev.target.dataset.pristine);
document.getElementById('formClient').addEventListener('submit', async (ev) => {
  ev.preventDefault();
  const btn = document.getElementById('btnAddClient');
  if (btn.disabled) return;
  const dlg = document.getElementById('dlgClient');
  const errEl = document.getElementById('errClient');
  errEl.textContent = '';
  btn.disabled = true;
  try {
    const descInput = document.getElementById('cDesc');
    const desc = descInput.value.trim();
    const profile = {
      id: document.getElementById('cId').value || '',
      name: document.getElementById('cName').value.trim(),
      allow_all_models: document.getElementById('cAllowAll').checked,
      capture_bodies: document.getElementById('cCapture').checked,
      default_params: parseJsonField('cDefaults', 'Default Params JSON'),
      enabled: document.getElementById('cEnabled').checked,
      created_at: ''
    };
    if (desc || descInput.dataset.pristine !== '1') profile.description = desc;
    await api('/api/admin/clients', { method: 'POST', body: JSON.stringify(profile) });
    closeDialog('dlgClient');
    await refreshAll();
    toast('Saved client profile', true);
  } catch (e) {
    const msg = e.message || String(e);
    errEl.textContent = msg;
    if (!dlg.open) toast(msg, false);
  } finally {
    btn.disabled = false;
  }
});

document.getElementById('formExposure').addEventListener('submit', async (ev) => {
  ev.preventDefault();
  const btn = document.getElementById('btnAddExposure');
  if (btn.disabled) return;
  const dlg = document.getElementById('dlgExposure');
  const errEl = document.getElementById('errExposure');
  errEl.textContent = '';
  btn.disabled = true;
  try {
    const clientId = document.getElementById('eClient').value.trim();
    if (!clientId) throw new Error('Select a Client Profile');
    const overrides = parseJsonField('eOverrides', 'Param Overrides JSON');
    await api('/api/admin/exposures', { method: 'POST', body: JSON.stringify({
      id: document.getElementById('eId').value || '',
      client_id: clientId,
      model_name: document.getElementById('eModel').value.trim(),
      backend_id: document.getElementById('eBackend').value.trim() || null,
      upstream_model: document.getElementById('eUpstream').value.trim() || null,
      input_modalities: csv('eInMod'),
      output_modalities: csv('eOutMod'),
      supported_parameters: csv('eSupParams'),
      context_override: document.getElementById('eCtx').value ? parseInt(document.getElementById('eCtx').value, 10) : null,
      param_overrides: overrides,
      enabled: document.getElementById('eEnabled').checked
    })});
    closeDialog('dlgExposure');
    await refreshAll();
    toast('Saved client exposure', true);
  } catch (e) {
    const msg = e.message || String(e);
    errEl.textContent = msg;
    if (!dlg.open) toast(msg, false);
  } finally {
    btn.disabled = false;
  }
});

// ---- Key Minting + Copy/Dismiss ----
document.getElementById('btnCreateClientKey').addEventListener('click', (ev) => withBusy(ev.currentTarget, async () => {
  const clientId = document.getElementById('kClientId').value.trim();
  if (!clientId) throw new Error('Select a Client Profile for the client key');
  const r = await api('/api/admin/keys', { method: 'POST', body: JSON.stringify({
    name: document.getElementById('ckName').value.trim(),
    role: 'client',
    client_id: clientId
  })});
  document.getElementById('newClientKeyVal').textContent = r.key;
  document.getElementById('newClientKeyBox').classList.remove('hidden');
  document.getElementById('ckName').value = '';
  await refreshAll();
}, 'Generated client API key'));

document.getElementById('btnCopyClientKey').addEventListener('click', (ev) =>
  copyText(document.getElementById('newClientKeyVal').textContent || '', ev.currentTarget));
document.getElementById('btnDismissClientKey').addEventListener('click', () => {
  document.getElementById('newClientKeyVal').textContent = '';
  document.getElementById('newClientKeyBox').classList.add('hidden');
});

document.getElementById('btnCreateAdminKey').addEventListener('click', (ev) => withBusy(ev.currentTarget, async () => {
  const r = await api('/api/admin/keys', { method: 'POST', body: JSON.stringify({
    name: document.getElementById('akName').value.trim(),
    role: 'admin',
    client_id: null
  })});
  document.getElementById('newAdminKeyVal').textContent = r.key;
  document.getElementById('newAdminKeyBox').classList.remove('hidden');
  document.getElementById('akName').value = '';
  await refreshAll();
}, 'Generated UEM admin token'));

document.getElementById('btnCopyAdminKey').addEventListener('click', (ev) =>
  copyText(document.getElementById('newAdminKeyVal').textContent || '', ev.currentTarget));
document.getElementById('btnDismissAdminKey').addEventListener('click', () => {
  document.getElementById('newAdminKeyVal').textContent = '';
  document.getElementById('newAdminKeyBox').classList.add('hidden');
});

// ---- Logs & Body Inspector ----
document.getElementById('btnRefreshLogs').addEventListener('click', (ev) => withBusy(ev.currentTarget, loadLogs));
document.getElementById('logClientFilter').addEventListener('keydown', (ev) => {
  if (ev.key === 'Enter') {
    ev.preventDefault();
    runSafe(loadLogs);
  }
});

async function loadLogs() {
  const seq = ++logsSeq;
  const cf = document.getElementById('logClientFilter').value.trim();
  const r = await api('/api/admin/logs?limit=100' + (cf ? '&client=' + encodeURIComponent(cf) : ''));
  if (seq !== logsSeq) return;
  document.getElementById('logsDisabledBanner').classList.toggle('hidden', !!r.logging_enabled);
  const reqs = r.requests || [];
  if (!reqs.length) {
    renderEmptyRow('reqLogsTbody', 8, r.logging_enabled ? 'No captured requests in scratch yet.' : 'Logging is disabled.');
  } else {
    document.getElementById('reqLogsTbody').innerHTML = reqs.map(x => `<tr>
      <td class="muted num">${esc(x.ts)}</td>
      <td>${esc(x.client_name)}</td>
      <td class="mono">${esc(x.endpoint)}</td>
      <td class="mono">${esc(x.requested_model)} &rarr; ${esc(x.upstream_model)}</td>
      <td><span class="pill ${Number(x.status) < 400 ? 'ok' : 'err'} num">${esc(x.status)}</span></td>
      <td class="td-right mono num">${esc(x.ttft_ms ?? '-')}ms / ${esc(x.total_ms)}ms</td>
      <td class="td-right mono num">${esc(x.prompt_tokens ?? '-')} / ${esc(x.completion_tokens ?? '-')}</td>
      <td class="td-right">${x.has_body ? `<button class="btn sec sm" data-action="view-body" data-id="${esc(x.request_id)}">Inspect</button>` : '<span class="muted">-</span>'}</td>
    </tr>`).join('');
  }
  const audits = r.audits || [];
  if (!audits.length) {
    renderEmptyRow('auditLogsTbody', 4, 'No audit events recorded yet.');
  } else {
    document.getElementById('auditLogsTbody').innerHTML = audits.map(a => `<tr>
      <td class="muted num">${esc(a.ts)}</td>
      <td><span class="tag info">${esc(a.category)}</span></td>
      <td class="mono">${esc(a.actor)}</td>
      <td>${esc(a.message)}</td>
    </tr>`).join('');
  }
}

async function viewBody(rid) {
  const b = await api('/api/admin/logs/' + encodeURIComponent(rid) + '/body');
  document.getElementById('dlgBodyTitle').textContent = 'Captured Body — ' + rid;
  document.getElementById('bmRawReq').textContent = prettyJson(b.raw_request);
  document.getElementById('bmRewReq').textContent = prettyJson(b.rewritten_request);
  document.getElementById('bmRawResp').textContent = prettyJson(b.raw_response);
  openDialog('dlgBody');
}

// ---- Stream Inspector (Collapsible SSE Rows) ----
function setInspStatus(kind, text) {
  const el = document.getElementById('inspStatus');
  el.className = 'status-dot ' + kind;
  el.textContent = text;
}

document.getElementById('btnInspStart').addEventListener('click', () => {
  stopInspector();
  sse = new EventSource('/api/admin/inspector/stream');
  setInspStatus('warn', 'Connecting…');
  sse.onopen = () => setInspStatus('ok', 'Connected');
  sse.onerror = () => {
    if (!sse || sse.readyState === EventSource.CLOSED) {
      stopInspector();
      setInspStatus('err', 'Disconnected');
      checkAuth();
    } else {
      setInspStatus('warn', 'Reconnecting…');
    }
  };
  sse.addEventListener('capture', ev => {
    let c;
    try { c = JSON.parse(ev.data); } catch { return; }
    const list = document.getElementById('liveList');
    const det = document.createElement('details');
    det.className = 'disclosure insp-row';
    det.innerHTML = `<summary>
      <span class="insp-summary-left">
        <strong>${esc(c.client_name)}</strong>
        <span class="tag">${esc(c.endpoint)}</span>
        <span class="mono">${esc(c.requested_model)} &rarr; ${esc(c.upstream_model)}</span>
      </span>
      <span class="insp-summary-right">
        <span class="pill ${Number(c.status) < 400 ? 'ok' : 'err'} num">${esc(c.status)}</span>
        <span class="muted mono num">${esc(c.ttft_ms ?? '-')}ms / ${esc(c.total_ms)}ms</span>
      </span>
    </summary>
    <div class="disclosure-body">
      <div class="grid2">
        <div><div class="pane-head"><span class="muted">Incoming Request</span></div><pre>${esc(prettyJson(c.raw_request))}</pre></div>
        <div><div class="pane-head"><span class="muted">Rewritten Request</span></div><pre>${esc(prettyJson(c.rewritten_request))}</pre></div>
      </div>
      <div class="inspector-raw"><div class="pane-head"><span class="muted">Raw Response</span></div><pre>${esc(prettyJson(c.raw_response))}</pre></div>
    </div>`;
    list.prepend(det);
    while (list.children.length > MAX_LIVE_ITEMS) {
      list.removeChild(list.lastChild);
    }
  });
});

function stopInspector() {
  if (sse) { sse.close(); sse = null; }
  setInspStatus('muted', 'Disconnected');
}
document.getElementById('btnInspStop').addEventListener('click', stopInspector);
document.getElementById('btnInspClear').addEventListener('click', () => {
  document.getElementById('liveList').innerHTML = '';
});

checkAuth();
