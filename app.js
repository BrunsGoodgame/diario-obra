// Diário de Obra — PWA offline-first com sincronização Supabase
import { createClient } from 'https://cdn.jsdelivr.net/npm/@supabase/supabase-js@2/+esm';

const SUPABASE_URL = 'https://cabzjjydujdvrrmppetk.supabase.co';
const SUPABASE_KEY = 'sb_publishable_KUrPciD-btABVSi5YVlniA_WRQEOWwG';
const sb = createClient(SUPABASE_URL, SUPABASE_KEY, { auth: { persistSession: true, autoRefreshToken: true } });

const TABLES = ['obras', 'listas', 'itens_lista', 'tipos_entrada', 'campos', 'dias', 'entradas', 'fotos'];
const TIPOS_CAMPO = [
  ['texto', 'Texto curto'], ['texto_longo', 'Texto longo'], ['numero', 'Número'], ['lista', 'Lista'],
  ['opcao', 'Opções fixas'], ['data', 'Data'], ['hora', 'Hora'], ['simnao', 'Sim / Não'],
  ['foto', 'Fotos'], ['ficheiro', 'Ficheiro (link/ref.)'], ['pessoa', 'Pessoa'],
];
const PAPEIS = [
  ['', '— nenhum —'], ['subempreiteiro', 'Subempreiteiro'], ['atividade', 'Atividade (define unidade)'],
  ['quantidade', 'Quantidade'], ['unidade', 'Unidade (texto)'], ['pessoas', 'N.º pessoas'], ['horas', 'Horas'],
  ['fornecedor', 'Fornecedor'], ['equipamento', 'Equipamento'], ['material', 'Material'],
];

const S = {
  uid: null, email: null, data: {}, syncing: false, lastSync: null, syncError: null, pending: 0,
  obraId: localStorage.getItem('obra_atual'), form: null, q: '', mes: null, started: false,
};
TABLES.forEach(t => (S.data[t] = new Map()));

/* ---------------- utilidades ---------------- */
const $ = (s, r = document) => r.querySelector(s);
const $$ = (s, r = document) => [...r.querySelectorAll(s)];
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const nowISO = () => new Date().toISOString();
const uuid = () => crypto.randomUUID();
const hoje = () => { const d = new Date(); d.setMinutes(d.getMinutes() - d.getTimezoneOffset()); return d.toISOString().slice(0, 10); };
const addDias = (data, n) => { const d = new Date(data + 'T12:00:00'); d.setDate(d.getDate() + n); return d.toISOString().slice(0, 10); };
const fmtData = (data, opt = { weekday: 'long', day: 'numeric', month: 'long', year: 'numeric' }) => new Date(data + 'T12:00:00').toLocaleDateString('pt-PT', opt);
const fmtN = n => (n == null || isNaN(n) ? '' : Number(n).toLocaleString('pt-PT', { maximumFractionDigits: 2 }));
const num = v => { if (v == null || v === '') return null; const n = typeof v === 'number' ? v : parseFloat(String(v).replace(',', '.')); return isNaN(n) ? null : n; };
const slug = s => s.normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().replace(/[^a-z0-9]+/g, '_').replace(/^_|_$/g, '') || 'campo';
const isHex = c => /^#[0-9a-fA-F]{6}$/.test(c || '');
const get = (t, id) => (id ? S.data[t].get(id) : undefined);
const alive = t => [...S.data[t].values()].filter(r => !r.deleted_at);
const byOrdem = (a, b) => (a.ordem ?? 0) - (b.ordem ?? 0) || String(a.nome).localeCompare(String(b.nome), 'pt');

/* ---------------- IndexedDB ---------------- */
let idb;
function openDB() {
  return new Promise((res, rej) => {
    const r = indexedDB.open('diario-obra', 1);
    r.onupgradeneeded = () => { const d = r.result; [...TABLES, 'outbox', 'blobs', 'meta'].forEach(s => { if (!d.objectStoreNames.contains(s)) d.createObjectStore(s); }); };
    r.onsuccess = () => res(r.result);
    r.onerror = () => rej(r.error);
  });
}
function tx(store, mode, fn) {
  return new Promise((res, rej) => {
    const t = idb.transaction(store, mode); let out;
    const r = fn(t.objectStore(store));
    if (r) r.onsuccess = () => { out = r.result; };
    t.oncomplete = () => res(out); t.onerror = () => rej(t.error); t.onabort = () => rej(t.error);
  });
}
const idbGet = (s, k) => tx(s, 'readonly', st => st.get(k));
const idbPut = (s, k, v) => tx(s, 'readwrite', st => st.put(v, k));
const idbDel = (s, k) => tx(s, 'readwrite', st => st.delete(k));
const idbCount = s => tx(s, 'readonly', st => st.count());
const idbClear = s => tx(s, 'readwrite', st => st.clear());
function idbEntries(s) {
  return new Promise((res, rej) => {
    const out = []; const t = idb.transaction(s, 'readonly'); const r = t.objectStore(s).openCursor();
    r.onsuccess = () => { const c = r.result; if (c) { out.push([c.key, c.value]); c.continue(); } };
    t.oncomplete = () => res(out); t.onerror = () => rej(t.error);
  });
}
async function loadLocal() {
  for (const t of TABLES) S.data[t] = new Map(await idbEntries(t));
  S.pending = await idbCount('outbox');
}
async function clearLocal() {
  for (const s of [...TABLES, 'outbox', 'blobs', 'meta']) await idbClear(s);
  TABLES.forEach(t => (S.data[t] = new Map()));
}

/* ---------------- gravação local + fila ---------------- */
let seq = Date.now();
async function save(t, row) {
  row.user_id = S.uid;
  row.updated_at = nowISO();
  if (!row.created_at) row.created_at = row.updated_at;
  if (row.deleted_at === undefined) row.deleted_at = null;
  S.data[t].set(row.id, row);
  await idbPut(t, row.id, row);
  await idbPut('outbox', t + ':' + row.id, { t, id: row.id, v: ++seq });
  S.pending = await idbCount('outbox');
  updateStatus();
  scheduleSync();
  return row;
}
async function remove(t, id) { const r = get(t, id); if (r) { r.deleted_at = nowISO(); await save(t, r); } }

async function diaId(obra, data) {
  const h = new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(S.uid + '|' + obra + '|' + data)));
  h[6] = (h[6] & 0x0f) | 0x50; h[8] = (h[8] & 0x3f) | 0x80;
  const x = [...h.slice(0, 16)].map(b => b.toString(16).padStart(2, '0')).join('');
  return `${x.slice(0, 8)}-${x.slice(8, 12)}-${x.slice(12, 16)}-${x.slice(16, 20)}-${x.slice(20, 32)}`;
}
async function ensureDia(obra, data) {
  const id = await diaId(obra, data);
  let d = get('dias', id);
  if (!d || d.deleted_at) { d = { ...(d || {}), id, obra_id: obra, data, deleted_at: null }; await save('dias', d); }
  return d;
}

/* ---------------- sincronização ---------------- */
let syncTimer;
function scheduleSync(ms = 1500) { clearTimeout(syncTimer); syncTimer = setTimeout(() => sync(), ms); }
const strip = r => { const o = {}; for (const k in r) if (!k.startsWith('_')) o[k] = r[k]; return o; };
function profundidade(it) { let d = 0, p = it.pai_id, guard = 0; while (p && guard++ < 20) { d++; p = get('itens_lista', p)?.pai_id; } return d; }

async function push() {
  const ob = await idbEntries('outbox');
  if (!ob.length) return;
  for (const t of TABLES) {
    let items = ob.filter(([, v]) => v.t === t);
    if (t === 'fotos') items = items.filter(([, v]) => { const r = get(t, v.id); return !r || !r._pendingUpload; });
    if (t === 'itens_lista') items.sort((a, b) => profundidade(get(t, a[1].id) || {}) - profundidade(get(t, b[1].id) || {}));
    for (let i = 0; i < items.length; i += 200) {
      const chunk = items.slice(i, i + 200);
      const rows = chunk.map(([, v]) => get(t, v.id)).filter(Boolean).map(strip);
      if (rows.length) { const { error } = await sb.from(t).upsert(rows); if (error) throw new Error(t + ': ' + error.message); }
      for (const [k, v] of chunk) { const cur = await idbGet('outbox', k); if (cur && cur.v === v.v) await idbDel('outbox', k); }
    }
  }
}
async function uploadFotos() {
  for (const f of S.data.fotos.values()) {
    if (!f._pendingUpload) continue;
    if (f.deleted_at) { f._pendingUpload = false; await idbPut('fotos', f.id, f); continue; }
    const blob = await idbGet('blobs', f.id);
    if (blob) {
      const { error } = await sb.storage.from('fotos').upload(f.storage_path, blob, { upsert: true, contentType: blob.type || 'image/jpeg' });
      if (error) throw new Error('foto: ' + error.message);
    }
    f._pendingUpload = false; await idbPut('fotos', f.id, f);
  }
}
async function pull() {
  for (const t of TABLES) {
    let since = (await idbGet('meta', 'pull_' + t)) || '1970-01-01T00:00:00Z';
    // margem de 2 min para não perder gravações de transações concorrentes
    const desde = new Date(new Date(since).getTime() - 120000).toISOString();
    let primeira = true;
    for (;;) {
      const { data, error } = await sb.from(t).select('*').gte('updated_at', primeira ? desde : since).order('updated_at', { ascending: true }).order('id').limit(1000);
      if (error) throw new Error(t + ': ' + error.message);
      for (const r of data) {
        if (await idbGet('outbox', t + ':' + r.id)) continue; // alteração local pendente ganha
        const loc = get(t, r.id);
        if (loc) for (const k in loc) if (k.startsWith('_')) r[k] = loc[k];
        S.data[t].set(r.id, r); await idbPut(t, r.id, r);
      }
      const prev = primeira ? desde : since;
      primeira = false;
      if (data.length && data[data.length - 1].updated_at > since) since = data[data.length - 1].updated_at;
      await idbPut('meta', 'pull_' + t, since);
      if (data.length < 1000 || since === prev) break;
    }
  }
}
async function ensureModelo() {
  if (alive('tipos_entrada').length || (await idbGet('meta', 'modelo_ok'))) return;
  const { error } = await sb.rpc('criar_modelo_base');
  if (error) throw new Error('modelo: ' + error.message);
  await idbPut('meta', 'modelo_ok', true);
  await pull();
}
async function sync() {
  if (!S.uid || S.syncing) return;
  if (!navigator.onLine) { updateStatus(); return; }
  S.syncing = true; updateStatus();
  try {
    const { data } = await sb.auth.getSession();
    if (!data.session) throw new Error('Sessão expirada — entra de novo (Configurar › Conta)');
    await push(); await uploadFotos(); await push(); await pull(); await ensureModelo();
    S.lastSync = new Date(); S.syncError = null;
  } catch (e) { console.warn(e); S.syncError = e.message || String(e); }
  finally {
    S.syncing = false; S.pending = await idbCount('outbox'); updateStatus();
    if (!emEdicao()) render();
  }
}
const emEdicao = () => location.hash.startsWith('#/entrada') || !!$('#modal .ov');

/* ---------------- dados de domínio ---------------- */
const obras = () => alive('obras').sort((a, b) => a.nome.localeCompare(b.nome, 'pt'));
const tiposOrd = () => alive('tipos_entrada').filter(t => t.ativo !== false && (!t.obra_id || t.obra_id === S.obraId)).sort(byOrdem);
const camposDe = tipoId => alive('campos').filter(c => c.tipo_id === tipoId).sort(byOrdem);
const listasOrd = () => alive('listas').filter(l => !l.obra_id || l.obra_id === S.obraId).sort((a, b) => a.nome.localeCompare(b.nome, 'pt'));
const listaZonas = () => alive('listas').find(l => l.chave === 'zonas');
const itensDe = listaId => alive('itens_lista').filter(i => i.lista_id === listaId && i.ativo !== false && (!i.obra_id || i.obra_id === S.obraId)).sort(byOrdem);
function caminho(id) {
  const out = []; let it = get('itens_lista', id), g = 0;
  while (it && g++ < 20) { out.unshift(it.nome); it = get('itens_lista', it.pai_id); }
  return out.join(' › ');
}
const nomeItem = id => get('itens_lista', id)?.nome || '';
const entradasObra = () => alive('entradas').filter(e => e.obra_id === S.obraId);
const fotosDe = entradaId => alive('fotos').filter(f => f.entrada_id === entradaId);
const corTipo = t => (isHex(t?.cor) ? t.cor : '#3B3F47');
const tagTipo = t => `<span class="tag" style="background:${corTipo(t)}1F;color:${corTipo(t)}">${esc(t?.nome || 'Entrada')}</span>`;

function valorLegivel(c, v) {
  if (v == null || v === '') return '';
  switch (c.tipo_campo) {
    case 'lista': return nomeItem(v) || '(item apagado)';
    case 'simnao': return v === true || v === 'true' ? 'Sim' : 'Não';
    case 'data': return fmtData(v, { day: 'numeric', month: 'short', year: 'numeric' });
    case 'numero': return fmtN(v);
    default: return String(v);
  }
}
function unidadeDe(tipoId, valores) {
  const cs = camposDe(tipoId);
  const cAt = cs.find(c => c.papel === 'atividade');
  if (cAt && valores[cAt.chave]) { const u = get('itens_lista', valores[cAt.chave])?.unidade; if (u) return u; }
  const cUn = cs.find(c => c.papel === 'unidade');
  return cUn ? valores[cUn.chave] || '' : '';
}
function resumo(tipoId, valores) {
  const partes = [];
  for (const c of camposDe(tipoId)) {
    if (c.tipo_campo === 'foto' || c.papel === 'unidade') continue;
    let v = valorLegivel(c, valores[c.chave]);
    if (!v) continue;
    if (c.papel === 'quantidade') { const u = unidadeDe(tipoId, valores); if (u) v += ' ' + u; }
    else if (c.papel === 'horas') v += ' h';
    else if (c.papel === 'pessoas') v += ' pessoas';
    const semRotulo = ['subempreiteiro', 'atividade', 'quantidade', 'fornecedor', 'equipamento', 'material'].includes(c.papel) || ['descricao', 'texto'].includes(c.chave);
    partes.push(semRotulo ? v : `${c.nome}: ${v}`);
  }
  return partes.join(' · ');
}
function somaPapel(ents, papel) {
  let s = 0;
  for (const e of ents) for (const c of camposDe(e.tipo_id)) if (c.papel === papel) s += num(e.valores?.[c.chave]) || 0;
  return s;
}
function subsDistintos(ents) {
  const set = new Set();
  for (const e of ents) for (const c of camposDe(e.tipo_id)) if (c.papel === 'subempreiteiro' && e.valores?.[c.chave]) set.add(e.valores[c.chave]);
  return set.size;
}

/* ---------------- fotos ---------------- */
const urlCache = new Map();
async function fotoURL(f) {
  if (urlCache.has(f.id)) return urlCache.get(f.id);
  let u = null;
  const b = await idbGet('blobs', f.id);
  if (b) u = URL.createObjectURL(b);
  else if (navigator.onLine) { const { data } = await sb.storage.from('fotos').createSignedUrl(f.storage_path, 6 * 3600); u = data?.signedUrl || null; }
  if (u) urlCache.set(f.id, u);
  return u;
}
function hydrate() {
  $$('img[data-foto]').forEach(async img => { const f = get('fotos', img.dataset.foto); if (!f) return; const u = await fotoURL(f); if (u) img.src = u; });
}
async function comprimir(file) {
  let src;
  try { src = await createImageBitmap(file, { imageOrientation: 'from-image' }); }
  catch { src = await new Promise((res, rej) => { const i = new Image(); i.onload = () => res(i); i.onerror = rej; i.src = URL.createObjectURL(file); }); }
  const w0 = src.width, h0 = src.height, k = Math.min(1, 1600 / Math.max(w0, h0));
  const w = Math.round(w0 * k), h = Math.round(h0 * k);
  const cv = document.createElement('canvas'); cv.width = w; cv.height = h;
  cv.getContext('2d').drawImage(src, 0, 0, w, h);
  const blob = await new Promise(r => cv.toBlob(r, 'image/jpeg', 0.8));
  return { blob, w, h };
}
const gps = () => new Promise(res => {
  if (!navigator.geolocation) return res(null);
  navigator.geolocation.getCurrentPosition(p => res({ lat: p.coords.latitude, lng: p.coords.longitude }), () => res(null), { timeout: 6000, maximumAge: 300000 });
});
function verFoto(url) {
  const v = document.createElement('div'); v.className = 'viewer';
  v.innerHTML = `<img src="${esc(url)}" alt="Foto">`; v.onclick = () => v.remove(); document.body.appendChild(v);
}

/* ---------------- modal genérico ---------------- */
function fieldHTML(f) {
  const v = f.value ?? '';
  const lab = `<span class="lab">${esc(f.label)}</span>`;
  switch (f.type) {
    case 'textarea': return `<label class="fld">${lab}<textarea name="${f.k}" placeholder="${esc(f.ph || '')}">${esc(v)}</textarea></label>`;
    case 'select': return `<label class="fld">${lab}<select name="${f.k}">${f.options.map(([ov, ol]) => `<option value="${esc(ov)}" ${String(ov) === String(v) ? 'selected' : ''}>${esc(ol)}</option>`).join('')}</select>${f.hint ? `<span class="hint">${esc(f.hint)}</span>` : ''}</label>`;
    case 'checkbox': return `<label class="check"><input type="checkbox" name="${f.k}" ${v ? 'checked' : ''}>${esc(f.label)}</label>`;
    case 'color': return `<label class="fld">${lab}<input type="color" name="${f.k}" value="${esc(isHex(v) ? v : '#3B3F47')}" style="height:46px;width:80px;border:1px solid var(--line2);border-radius:10px"></label>`;
    case 'date': return `<label class="fld">${lab}<input type="date" name="${f.k}" value="${esc(v)}"></label>`;
    case 'number': return `<label class="fld">${lab}<input type="text" inputmode="decimal" name="${f.k}" value="${esc(v)}" placeholder="${esc(f.ph || '')}"></label>`;
    default: return `<label class="fld">${lab}<input type="text" name="${f.k}" value="${esc(v)}" placeholder="${esc(f.ph || '')}" ${f.list ? `list="dl-${f.k}"` : ''}>${f.list ? `<datalist id="dl-${f.k}">${f.list.map(o => `<option value="${esc(o)}">`).join('')}</datalist>` : ''}${f.hint ? `<span class="hint">${esc(f.hint)}</span>` : ''}</label>`;
  }
}
function closeModal() { $('#modal').innerHTML = ''; }
function openForm({ title, fields, onSave, onDelete, saveLabel = 'Guardar' }) {
  const m = $('#modal');
  m.innerHTML = `<div class="ov"><form class="sheet"><h2>${esc(title)}</h2>${fields.map(fieldHTML).join('')}
    <div class="row-btns">${onDelete ? '<button type="button" class="btn danger" data-del>Apagar</button>' : ''}<span style="flex:1"></span>
    <button type="button" class="btn" data-cancel>Cancelar</button><button class="btn primary">${esc(saveLabel)}</button></div></form></div>`;
  $('[data-cancel]', m).onclick = closeModal;
  $('.ov', m).onclick = e => { if (e.target.classList.contains('ov')) closeModal(); };
  if (onDelete) $('[data-del]', m).onclick = async () => { if (confirm('Apagar? Esta ação não se desfaz na app.')) { await onDelete(); closeModal(); render(); } };
  $('form', m).onsubmit = async e => {
    e.preventDefault();
    const vals = {};
    for (const fd of fields) {
      const el = $(`[name="${fd.k}"]`, m); if (!el) continue;
      vals[fd.k] = fd.type === 'checkbox' ? el.checked : fd.type === 'number' ? num(el.value) : el.value.trim();
    }
    const err = await onSave(vals);
    if (err) { alert(err); return; }
    closeModal(); render();
  };
}

/* ---------------- formulários de configuração ---------------- */
function formObra(o) {
  openForm({
    title: o ? 'Editar obra' : 'Nova obra',
    fields: [
      { k: 'nome', label: 'Nome da obra', value: o?.nome },
      { k: 'codigo', label: 'Código', value: o?.codigo },
      { k: 'local', label: 'Local', value: o?.local },
      { k: 'data_inicio', label: 'Data de início', type: 'date', value: o?.data_inicio },
      { k: 'ativa', label: 'Obra ativa', type: 'checkbox', value: o ? o.ativa !== false : true },
    ],
    onSave: async v => {
      if (!v.nome) return 'Indica o nome da obra.';
      const row = o ? { ...o } : { id: uuid() };
      Object.assign(row, { nome: v.nome, codigo: v.codigo || null, local: v.local || null, data_inicio: v.data_inicio || null, ativa: v.ativa });
      await save('obras', row);
      if (!S.obraId || !get('obras', S.obraId)) setObra(row.id);
    },
    onDelete: o ? () => remove('obras', o.id) : null,
  });
}
function formDia(d) {
  openForm({
    title: 'Dia ' + fmtData(d.data, { day: 'numeric', month: 'short', year: 'numeric' }),
    fields: [
      { k: 'meteorologia', label: 'Meteorologia', value: d.meteorologia, list: ['Sol', 'Nublado', 'Chuva', 'Chuva forte', 'Vento forte', 'Nevoeiro'] },
      { k: 'temperatura', label: 'Temperatura (°C)', type: 'number', value: d.temperatura },
      { k: 'notas', label: 'Notas gerais do dia', type: 'textarea', value: d.notas },
    ],
    onSave: async v => { Object.assign(d, { meteorologia: v.meteorologia || null, temperatura: v.temperatura, notas: v.notas || null }); await save('dias', d); },
  });
}
function formLista(l) {
  openForm({
    title: l ? 'Editar lista' : 'Nova lista',
    fields: [
      { k: 'nome', label: 'Nome da lista', value: l?.nome, ph: 'ex: Frentes de trabalho' },
      { k: 'hierarquica', label: 'Hierárquica (níveis, ex: Edifício › Piso › Zona)', type: 'checkbox', value: l?.hierarquica },
      { k: 'ambito', label: 'Âmbito', type: 'select', value: l?.obra_id ? 'obra' : 'geral', options: [['geral', 'Geral (todas as obras)'], ['obra', 'Só nesta obra']] },
    ],
    onSave: async v => {
      if (!v.nome) return 'Indica o nome.';
      const row = l ? { ...l } : { id: uuid(), chave: slug(v.nome) };
      Object.assign(row, { nome: v.nome, hierarquica: v.hierarquica, obra_id: v.ambito === 'obra' ? S.obraId : null });
      await save('listas', row);
      if (!l) location.hash = '#/config/lista/' + row.id;
    },
    onDelete: l ? async () => { await remove('listas', l.id); location.hash = '#/config'; } : null,
  });
}
function formItem(lista, it) {
  const outros = itensDe(lista.id).filter(i => !it || i.id !== it.id);
  const fields = [{ k: 'nome', label: 'Nome', value: it?.nome }];
  if (!lista.hierarquica) fields.push({ k: 'unidade', label: 'Unidade (ml, m², m³, un, kg…)', value: it?.unidade, list: ['ml', 'm²', 'm³', 'un', 'kg', 'ton', 'h', 'vg'] });
  if (lista.hierarquica) fields.push({ k: 'pai_id', label: 'Dentro de', type: 'select', value: it?.pai_id || '', options: [['', '— nível de topo —'], ...outros.map(i => [i.id, caminho(i.id)]).sort((a, b) => a[1].localeCompare(b[1], 'pt'))] });
  if (!lista.hierarquica) fields.push({ k: 'quantidade_prevista', label: 'Quantidade prevista na obra (opcional)', type: 'number', value: it?.quantidade_prevista });
  fields.push({ k: 'ambito', label: 'Âmbito', type: 'select', value: it ? (it.obra_id ? 'obra' : 'geral') : (lista.chave === 'zonas' ? 'obra' : 'geral'), options: [['geral', 'Geral (todas as obras)'], ['obra', 'Só nesta obra']] });
  fields.push({ k: 'ativo', label: 'Ativo (aparece nas escolhas)', type: 'checkbox', value: it ? it.ativo !== false : true });
  openForm({
    title: it ? 'Editar item' : 'Novo item em ' + lista.nome, fields,
    onSave: async v => {
      if (!v.nome) return 'Indica o nome.';
      const row = it ? { ...it } : { id: uuid(), lista_id: lista.id, ordem: itensDe(lista.id).length, extra: {} };
      Object.assign(row, { nome: v.nome, unidade: v.unidade || null, pai_id: v.pai_id || null, quantidade_prevista: v.quantidade_prevista ?? null, obra_id: v.ambito === 'obra' ? S.obraId : null, ativo: v.ativo });
      if (row.pai_id === row.id) row.pai_id = null;
      await save('itens_lista', row);
    },
    onDelete: it ? () => remove('itens_lista', it.id) : null,
  });
}
function formTipo(t) {
  openForm({
    title: t ? 'Editar tipo de entrada' : 'Novo tipo de entrada',
    fields: [
      { k: 'nome', label: 'Nome', value: t?.nome, ph: 'ex: Betonagem, Ensaio, Visita' },
      { k: 'cor', label: 'Cor', type: 'color', value: t?.cor || '#1C5D99' },
      { k: 'ambito', label: 'Âmbito', type: 'select', value: t?.obra_id ? 'obra' : 'geral', options: [['geral', 'Geral (todas as obras)'], ['obra', 'Só nesta obra']] },
      { k: 'ativo', label: 'Ativo', type: 'checkbox', value: t ? t.ativo !== false : true },
    ],
    onSave: async v => {
      if (!v.nome) return 'Indica o nome.';
      const row = t ? { ...t } : { id: uuid(), chave: slug(v.nome), ordem: tiposOrd().length + 1 };
      Object.assign(row, { nome: v.nome, cor: v.cor, obra_id: v.ambito === 'obra' ? S.obraId : null, ativo: v.ativo });
      await save('tipos_entrada', row);
      if (!t) location.hash = '#/config/tipo/' + row.id;
    },
    onDelete: t ? async () => { await remove('tipos_entrada', t.id); location.hash = '#/config'; } : null,
  });
}
function formCampo(tipo, c) {
  openForm({
    title: c ? 'Editar campo' : 'Novo campo em ' + tipo.nome,
    fields: [
      { k: 'nome', label: 'Nome do campo', value: c?.nome },
      { k: 'tipo_campo', label: 'Tipo de campo', type: 'select', value: c?.tipo_campo || 'texto', options: TIPOS_CAMPO },
      { k: 'lista_id', label: 'Lista (se o tipo for "Lista")', type: 'select', value: c?.lista_id || '', options: [['', '—'], ...listasOrd().map(l => [l.id, l.nome])] },
      { k: 'opcoes', label: 'Opções (se for "Opções fixas"), separadas por vírgula', value: (c?.opcoes || []).join(', '), ph: 'Baixa, Média, Alta' },
      { k: 'papel', label: 'Significado (para relatórios e para o Claude)', type: 'select', value: c?.papel || '', options: PAPEIS },
      { k: 'obrigatorio', label: 'Obrigatório', type: 'checkbox', value: c?.obrigatorio },
      { k: 'somar', label: 'Somar nos relatórios (campos numéricos)', type: 'checkbox', value: c?.somar },
    ],
    onSave: async v => {
      if (!v.nome) return 'Indica o nome.';
      if (v.tipo_campo === 'lista' && !v.lista_id) return 'Escolhe a lista para este campo.';
      const row = c ? { ...c } : { id: uuid(), tipo_id: tipo.id, ordem: camposDe(tipo.id).length + 1 };
      if (!c) { let k = slug(v.nome), n = 2; const usadas = new Set(S.data.campos.size ? [...S.data.campos.values()].filter(x => x.tipo_id === tipo.id).map(x => x.chave) : []); while (usadas.has(k)) k = slug(v.nome) + '_' + n++; row.chave = k; }
      Object.assign(row, {
        nome: v.nome, tipo_campo: v.tipo_campo, lista_id: v.tipo_campo === 'lista' ? v.lista_id : null,
        opcoes: v.tipo_campo === 'opcao' ? v.opcoes.split(',').map(s => s.trim()).filter(Boolean) : [],
        papel: v.papel || null, obrigatorio: v.obrigatorio, somar: v.tipo_campo === 'numero' && v.somar,
      });
      await save('campos', row);
    },
    onDelete: c ? () => remove('campos', c.id) : null,
  });
}
async function criarItemPrompt(listaId) {
  const l = get('listas', listaId); if (!l) return null;
  const nome = prompt(l.hierarquica ? `Novo em "${l.nome}" (usa > para níveis, ex: Edifício A > Piso 2 > Norte)` : `Novo item em "${l.nome}"`);
  if (!nome || !nome.trim()) return null;
  if (l.hierarquica) return criarCaminho(listaId, nome);
  let unidade = null;
  if (l.chave === 'atividades') unidade = prompt('Unidade desta atividade (ml, m², m³, un, kg, h…)', 'un') || null;
  const it = { id: uuid(), lista_id: listaId, obra_id: null, nome: nome.trim(), unidade, ordem: itensDe(listaId).length, ativo: true, extra: {} };
  await save('itens_lista', it);
  return it.id;
}
async function criarCaminho(listaId, txt) {
  const partes = txt.split(/›|>/).map(s => s.trim()).filter(Boolean);
  let pai = null;
  for (const p of partes) {
    let ex = alive('itens_lista').find(i => i.lista_id === listaId && (i.pai_id || null) === pai && i.nome.toLowerCase() === p.toLowerCase() && (!i.obra_id || i.obra_id === S.obraId));
    if (!ex) { ex = { id: uuid(), lista_id: listaId, obra_id: S.obraId, pai_id: pai, nome: p, ordem: 0, ativo: true, extra: {} }; await save('itens_lista', ex); }
    pai = ex.id;
  }
  return pai;
}

/* ---------------- shell ---------------- */
const ICONS = {
  hoje: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><rect x="3" y="4" width="18" height="17" rx="2"/><path d="M3 9h18M8 2v4M16 2v4"/></svg>',
  diario: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M4 4h12l4 4v12H4z"/><path d="M8 12h8M8 16h6"/></svg>',
  rel: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M4 20V10M10 20V4M16 20v-7M22 20H2"/></svg>',
  cfg: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><circle cx="12" cy="12" r="3"/><path d="M12 2v3M12 19v3M2 12h3M19 12h3M4.9 4.9l2.1 2.1M17 17l2.1 2.1M4.9 19.1L7 17M17 7l2.1-2.1"/></svg>',
};
function setObra(id) { S.obraId = id; localStorage.setItem('obra_atual', id || ''); }
function pickObra() { if (!S.obraId || !get('obras', S.obraId) || get('obras', S.obraId).deleted_at) { const o = obras().find(o => o.ativa !== false) || obras()[0]; setObra(o?.id || null); } }

function renderShell() {
  pickObra();
  const os = obras();
  $('#top').innerHTML = `<span class="brand">Diário de Obra</span>
    ${os.length ? `<select id="sel-obra" aria-label="Obra">${os.map(o => `<option value="${o.id}" ${o.id === S.obraId ? 'selected' : ''}>${esc(o.nome)}${o.ativa === false ? ' (inativa)' : ''}</option>`).join('')}</select>` : ''}
    <button class="status" id="st" aria-label="Estado da sincronização"></button>`;
  const sel = $('#sel-obra'); if (sel) sel.onchange = () => { setObra(sel.value); render(); };
  $('#st').onclick = () => { if (S.syncError) alert('Erro de sincronização:\n' + S.syncError); sync(); };
  const r = location.hash;
  const on = p => (r.startsWith(p) ? 'on' : '');
  $('#nav').innerHTML = `<a href="#/dia/${hoje()}" class="${on('#/dia') || on('#/entrada')}">${ICONS.hoje}Dia</a>
    <a href="#/diario" class="${on('#/diario')}">${ICONS.diario}Diário</a>
    <a href="#/relatorios" class="${on('#/relatorios')}">${ICONS.rel}Relatórios</a>
    <a href="#/config" class="${on('#/config')}">${ICONS.cfg}Configurar</a>`;
  updateStatus();
}
function updateStatus() {
  const st = $('#st'); if (!st) return;
  let cls = '', txt;
  if (S.syncing) { cls = 'busy'; txt = 'A sincronizar…'; }
  else if (!navigator.onLine) { cls = 'off'; txt = 'Offline' + (S.pending ? ` · ${S.pending} por sincronizar` : ''); }
  else if (S.syncError) { cls = 'err'; txt = 'Erro de sincronização'; }
  else if (S.pending) { cls = 'off'; txt = `${S.pending} por sincronizar`; }
  else txt = S.lastSync ? 'Sincronizado ' + S.lastSync.toLocaleTimeString('pt-PT', { hour: '2-digit', minute: '2-digit' }) : 'Online';
  st.innerHTML = `<span class="dot ${cls}"></span>${esc(txt)}`;
}

/* ---------------- router ---------------- */
function render() {
  if (!S.uid) return;
  renderShell();
  const parts = location.hash.replace(/^#\/?/, '').split('/');
  const main = $('#main');
  const [a, b, c] = parts;
  if (!obras().length && a !== 'config') { main.innerHTML = viewSemObra(); bindSemObra(); return; }
  if (a !== 'entrada') S.form = null;
  if (a === 'dia') { viewDia(b || hoje()); }
  else if (a === 'entrada') { viewEntrada(b, c); }
  else if (a === 'diario') { viewDiario(); }
  else if (a === 'relatorios') { viewRelatorios(); }
  else if (a === 'config' && b === 'lista') { viewLista(c); }
  else if (a === 'config' && b === 'tipo') { viewTipo(c); }
  else if (a === 'config') { viewConfig(); }
  else { location.hash = '#/dia/' + hoje(); return; }
  hydrate();
}

function viewSemObra() {
  return `<div class="empty"><h1 style="margin-bottom:8px">Bem-vindo</h1><p>Começa por criar a tua primeira obra.</p>
    <button class="btn primary" id="nova-obra">+ Criar obra</button>
    ${S.syncing ? '<p class="muted">A sincronizar dados da nuvem…</p>' : ''}</div>`;
}
function bindSemObra() { $('#nova-obra').onclick = () => formObra(null); }

/* ---------------- vista: Dia ---------------- */
async function viewDia(data) {
  const main = $('#main');
  const ents = entradasObra().filter(e => e.data === data).sort((x, y) => (x.hora || '').localeCompare(y.hora || '') || x.created_at.localeCompare(y.created_at));
  const id = await diaId(S.obraId, data);
  const dia = get('dias', id);
  const nFotos = ents.reduce((s, e) => s + fotosDe(e.id).length, 0);
  main.innerHTML = `
    <div class="datebar">
      <button class="btn icon" id="prev" aria-label="Dia anterior">‹</button>
      <input type="date" id="dt" value="${data}" aria-label="Data">
      <button class="btn icon" id="next" aria-label="Dia seguinte">›</button>
      ${data !== hoje() ? `<button class="btn sm" id="hj">Hoje</button>` : ''}
    </div>
    <div class="between" style="margin-bottom:10px"><h1 style="text-transform:capitalize">${esc(fmtData(data))}</h1></div>
    <div class="card click" id="dia-card">
      <div class="between"><span class="muted">Meteorologia e notas do dia</span><span class="muted">Editar</span></div>
      <div style="margin-top:4px">${dia && (dia.meteorologia || dia.temperatura != null) ? `<b>${esc(dia.meteorologia || '')}</b>${dia.temperatura != null ? ` · ${fmtN(dia.temperatura)} °C` : ''}` : '<span class="muted">—</span>'}</div>
      ${dia?.notas ? `<div style="margin-top:4px;white-space:pre-wrap">${esc(dia.notas)}</div>` : ''}
    </div>
    <div class="stats">
      <div class="card"><div class="big">${fmtN(somaPapel(ents, 'pessoas'))}</div><div class="muted">pessoas</div></div>
      <div class="card"><div class="big">${subsDistintos(ents)}</div><div class="muted">subempreiteiros</div></div>
      <div class="card"><div class="big">${nFotos}</div><div class="muted">fotos</div></div>
    </div>
    <div class="sec">Entradas do dia (${ents.length})</div>
    ${ents.length ? ents.map(e => cardEntrada(e)).join('') : '<div class="empty">Sem entradas. Carrega no + para registar.</div>'}
    <button class="fab" id="fab" aria-label="Nova entrada">+</button>`;
  $('#prev').onclick = () => (location.hash = '#/dia/' + addDias(data, -1));
  $('#next').onclick = () => (location.hash = '#/dia/' + addDias(data, 1));
  $('#dt').onchange = e => e.target.value && (location.hash = '#/dia/' + e.target.value);
  const hj = $('#hj'); if (hj) hj.onclick = () => (location.hash = '#/dia/' + hoje());
  $('#dia-card').onclick = async () => formDia(dia && !dia.deleted_at ? dia : await ensureDia(S.obraId, data));
  $('#fab').onclick = () => (location.hash = '#/entrada/novo/' + data);
  $$('[data-ent]').forEach(el => (el.onclick = e => { if (e.target.tagName === 'IMG') return; location.hash = '#/entrada/' + el.dataset.ent; }));
  $$('.mini img').forEach(img => (img.onclick = () => img.src && verFoto(img.src)));
  hydrate();
}
function cardEntrada(e, comData) {
  const t = get('tipos_entrada', e.tipo_id);
  const fs = fotosDe(e.id);
  return `<div class="card click" data-ent="${e.id}">
    <div class="between">${tagTipo(t)}<span class="muted small">${comData ? esc(fmtData(e.data, { day: 'numeric', month: 'short', year: 'numeric' })) + ' · ' : ''}${esc(e.zona_id ? caminho(e.zona_id) : '')}${e.hora ? ' · ' + esc(e.hora.slice(0, 5)) : ''}</span></div>
    <div style="margin-top:6px;font-size:14px">${esc(e.texto || '')}</div>
    ${e.tags?.length ? `<div style="margin-top:4px">${e.tags.map(x => `<span class="chip">#${esc(x)}</span>`).join('')}</div>` : ''}
    ${fs.length ? `<div class="mini">${fs.slice(0, 6).map(f => `<img data-foto="${f.id}" alt="Foto">`).join('')}${fs.length > 6 ? `<span class="muted">+${fs.length - 6}</span>` : ''}</div>` : ''}
  </div>`;
}

/* ---------------- vista: Entrada (formulário dinâmico) ---------------- */
function initForm(idOrNovo, data) {
  if (idOrNovo === 'novo') {
    if (S.form && S.form.isNew && S.form.data0 === data) return;
    const t = tiposOrd()[0];
    S.form = { id: uuid(), isNew: true, data0: data, data: data || hoje(), hora: null, tipo_id: t?.id || null, valores: {}, zona_id: null, tags: [], fotosNovas: [], fotosRemover: new Set() };
  } else {
    if (S.form && S.form.id === idOrNovo) return;
    const e = get('entradas', idOrNovo);
    if (!e) { S.form = null; return; }
    S.form = { id: e.id, isNew: false, data: e.data, hora: e.hora, tipo_id: e.tipo_id, valores: { ...(e.valores || {}) }, zona_id: e.zona_id, tags: [...(e.tags || [])], fotosNovas: [], fotosRemover: new Set() };
  }
}
function collectForm() {
  const f = S.form; const root = $('#form-entrada'); if (!f || !root) return;
  $$('[data-campo]', root).forEach(el => {
    const k = el.dataset.campo, tp = el.dataset.tipo;
    if (tp === 'simnao') { f.valores[k] = el.checked; return; }
    let v = el.value;
    if (v === '' || v === '__novo__') { delete f.valores[k]; return; }
    if (tp === 'numero') { const n = num(v); if (n == null) { delete f.valores[k]; return; } v = n; }
    f.valores[k] = v;
  });
  const z = $('[data-zona]', root); if (z) f.zona_id = z.value && z.value !== '__novo__' ? z.value : null;
  f.data = $('#f-data', root).value || f.data;
  f.hora = $('#f-hora', root).value || null;
  f.tags = $('#f-tags', root).value.split(/[\s,]+/).map(s => s.replace(/^#/, '').trim()).filter(Boolean);
}
function optsLista(listaId, val, hier) {
  const items = itensDe(listaId).map(i => [i.id, hier ? caminho(i.id) : i.nome + (i.unidade ? ` (${i.unidade})` : '')]);
  if (hier) items.sort((a, b) => a[1].localeCompare(b[1], 'pt'));
  if (val && !items.find(x => x[0] === val) && get('itens_lista', val)) items.unshift([val, (hier ? caminho(val) : nomeItem(val)) + ' (inativo)']);
  return `<option value="">— escolher —</option>${items.map(([id, n]) => `<option value="${id}" ${id === val ? 'selected' : ''}>${esc(n)}</option>`).join('')}<option value="__novo__">+ Adicionar novo…</option>`;
}
function acumuladoHint(c) {
  const f = S.form; const cs = camposDe(f.tipo_id);
  const cSub = cs.find(x => x.papel === 'subempreiteiro'), cAt = cs.find(x => x.papel === 'atividade');
  if (!cAt || !f.valores[cAt.chave]) return '';
  const mes = f.data.slice(0, 7);
  const ents = entradasObra().filter(e => e.id !== f.id && e.tipo_id === f.tipo_id && e.data.startsWith(mes) && e.valores?.[cAt.chave] === f.valores[cAt.chave] && (!cSub || e.valores?.[cSub.chave] === f.valores[cSub.chave]));
  const tot = ents.reduce((s, e) => s + (num(e.valores?.[c.chave]) || 0), 0);
  const un = unidadeDe(f.tipo_id, f.valores);
  return `<span class="hint">Acumulado no mês${cSub && f.valores[cSub.chave] ? ' (este sub)' : ''}: ${fmtN(tot)} ${esc(un)} — com esta entrada: <b data-acum="${c.chave}" data-base="${tot}" data-un="${esc(un)}">${fmtN(tot + (num(f.valores[c.chave]) || 0))} ${esc(un)}</b></span>`;
}
function fotosBloco() {
  const f = S.form;
  const exist = f.isNew ? [] : fotosDe(f.id).filter(x => !f.fotosRemover.has(x.id));
  return `<div class="fld"><span class="lab">Fotos (${exist.length + f.fotosNovas.length})</span><div class="fotos">
    ${exist.map(x => `<div class="th"><img data-foto="${x.id}" alt="Foto"><button type="button" data-rmf="${x.id}" aria-label="Remover foto">×</button></div>`).join('')}
    ${f.fotosNovas.map((x, i) => `<div class="th"><img src="${x.url}" alt="Foto nova"><button type="button" data-rmn="${i}" aria-label="Remover foto">×</button></div>`).join('')}
    <label class="add" aria-label="Adicionar fotos">+<input type="file" accept="image/*" multiple id="f-fotos" hidden></label>
  </div></div>`;
}
function campoHTML(c) {
  const f = S.form, v = f.valores[c.chave];
  const lab = `<span class="lab">${esc(c.nome)}${c.obrigatorio ? ' *' : ''}</span>`;
  switch (c.tipo_campo) {
    case 'texto': case 'pessoa': case 'ficheiro':
      return `<label class="fld">${lab}<input type="text" data-campo="${c.chave}" value="${esc(v ?? '')}" ${c.tipo_campo === 'ficheiro' ? 'placeholder="link ou referência do documento"' : ''}></label>`;
    case 'texto_longo': return `<label class="fld">${lab}<textarea data-campo="${c.chave}">${esc(v ?? '')}</textarea></label>`;
    case 'numero': {
      const un = c.papel === 'quantidade' ? unidadeDe(f.tipo_id, f.valores) : c.papel === 'horas' ? 'h' : '';
      return `<label class="fld">${lab}<div class="num"><input type="text" inputmode="decimal" data-campo="${c.chave}" data-tipo="numero" value="${v ?? ''}">${un ? `<span class="un">${esc(un)}</span>` : ''}</div>${c.papel === 'quantidade' ? acumuladoHint(c) : ''}</label>`;
    }
    case 'lista': {
      const l = get('listas', c.lista_id);
      if (!l || l.deleted_at) return `<div class="fld">${lab}<span class="err">Lista em falta — corrige em Configurar.</span></div>`;
      return `<label class="fld">${lab}<select data-campo="${c.chave}" data-lista="${c.lista_id}" data-rerender>${optsLista(c.lista_id, v, l.hierarquica)}</select></label>`;
    }
    case 'opcao': return `<label class="fld">${lab}<select data-campo="${c.chave}" data-rerender><option value="">— escolher —</option>${(c.opcoes || []).map(o => `<option ${o === v ? 'selected' : ''}>${esc(o)}</option>`).join('')}</select></label>`;
    case 'data': return `<label class="fld">${lab}<input type="date" data-campo="${c.chave}" value="${esc(v ?? '')}"></label>`;
    case 'hora': return `<label class="fld">${lab}<input type="time" data-campo="${c.chave}" value="${esc(v ?? '')}"></label>`;
    case 'simnao': return `<label class="check"><input type="checkbox" data-campo="${c.chave}" data-tipo="simnao" ${v === true ? 'checked' : ''}>${esc(c.nome)}</label>`;
    case 'foto': return '%%FOTOS%%';
    default: return '';
  }
}
function viewEntrada(idOrNovo, data) {
  initForm(idOrNovo, data);
  const main = $('#main'), f = S.form;
  if (!f) { main.innerHTML = '<div class="empty">Entrada não encontrada.</div>'; return; }
  const tipos = tiposOrd();
  if (!f.tipo_id && tipos[0]) f.tipo_id = tipos[0].id;
  const cs = camposDe(f.tipo_id);
  let campos = cs.map(campoHTML).join('');
  campos = campos.includes('%%FOTOS%%') ? campos.replace('%%FOTOS%%', fotosBloco()).replaceAll('%%FOTOS%%', '') : campos + fotosBloco();
  const lz = listaZonas();
  main.innerHTML = `<form id="form-entrada" autocomplete="off">
    <div class="between" style="margin-bottom:12px"><h1>${f.isNew ? 'Nova entrada' : 'Editar entrada'}</h1><a href="#/dia/${f.data}" class="muted">Cancelar</a></div>
    <div class="sec" style="margin-top:0">Tipo</div>
    <div class="chips" style="margin-bottom:14px">${tipos.map(t => `<button type="button" data-tp="${t.id}" class="${t.id === f.tipo_id ? 'on' : ''}">${esc(t.nome)}</button>`).join('')}
      <button type="button" id="novo-tipo" style="border-style:dashed">+ Novo tipo</button></div>
    ${tipos.length ? '' : '<p class="muted">Ainda não há tipos de entrada. A sincronização inicial cria o modelo base — confirma que tens rede.</p>'}
    <div class="row wrap" style="gap:8px">
      <label class="fld" style="flex:1 1 150px"><span class="lab">Data</span><input type="date" id="f-data" value="${f.data}"></label>
      <label class="fld" style="flex:1 1 110px"><span class="lab">Hora (opcional)</span><input type="time" id="f-hora" value="${esc((f.hora || '').slice(0, 5))}"></label>
    </div>
    ${campos}
    ${lz ? `<label class="fld"><span class="lab">Zona</span><select data-zona data-lista="${lz.id}" data-rerender>${optsLista(lz.id, f.zona_id, lz.hierarquica)}</select></label>` : ''}
    <label class="fld"><span class="lab">Tags</span><input type="text" id="f-tags" value="${esc(f.tags.map(t => '#' + t).join(' '))}" placeholder="#pendente #fiscalização"></label>
    <div class="save-bar">${!f.isNew ? '<button type="button" class="btn danger" id="apagar">Apagar</button>' : ''}<button class="btn primary">Guardar entrada</button></div>
  </form>`;
  bindEntrada();
}
function bindEntrada() {
  const f = S.form, root = $('#form-entrada');
  $$('[data-tp]', root).forEach(b => (b.onclick = () => { collectForm(); f.tipo_id = b.dataset.tp; viewEntrada(f.isNew ? 'novo' : f.id, f.data0); hydrate(); }));
  $('#novo-tipo').onclick = () => { collectForm(); formTipo(null); };
  $$('[data-rerender]', root).forEach(sel => (sel.onchange = async () => {
    if (sel.value === '__novo__') {
      const id = await criarItemPrompt(sel.dataset.lista);
      if (id) { const opt = document.createElement('option'); opt.value = id; sel.appendChild(opt); sel.value = id; } else sel.value = '';
    }
    collectForm(); viewEntrada(f.isNew ? 'novo' : f.id, f.data0); hydrate();
  }));
  $$('[data-tipo="numero"]', root).forEach(inp => (inp.oninput = () => {
    const b = $(`[data-acum="${inp.dataset.campo}"]`, root);
    if (b) b.textContent = `${fmtN(num(b.dataset.base) + (num(inp.value) || 0))} ${b.dataset.un}`;
  }));
  $('#f-data', root).onchange = () => { collectForm(); viewEntrada(f.isNew ? 'novo' : f.id, f.data0); hydrate(); };
  const inF = $('#f-fotos', root);
  if (inF) inF.onchange = async () => {
    collectForm();
    const files = [...inF.files]; if (!files.length) return;
    const pos = await gps();
    for (const file of files) {
      try { const { blob, w, h } = await comprimir(file); f.fotosNovas.push({ id: uuid(), blob, w, h, url: URL.createObjectURL(blob), lat: pos?.lat ?? null, lng: pos?.lng ?? null, tirada_em: new Date(file.lastModified || Date.now()).toISOString() }); }
      catch (e) { alert('Não consegui ler a imagem ' + file.name); }
    }
    viewEntrada(f.isNew ? 'novo' : f.id, f.data0); hydrate();
  };
  $$('[data-rmf]', root).forEach(b => (b.onclick = () => { collectForm(); f.fotosRemover.add(b.dataset.rmf); viewEntrada(f.id); hydrate(); }));
  $$('[data-rmn]', root).forEach(b => (b.onclick = () => { collectForm(); f.fotosNovas.splice(+b.dataset.rmn, 1); viewEntrada(f.isNew ? 'novo' : f.id, f.data0); hydrate(); }));
  $$('.fotos img', root).forEach(img => (img.onclick = () => img.src && verFoto(img.src)));
  const ap = $('#apagar', root);
  if (ap) ap.onclick = async () => {
    if (!confirm('Apagar esta entrada e as suas fotos?')) return;
    for (const x of fotosDe(f.id)) await remove('fotos', x.id);
    await remove('entradas', f.id);
    const d = f.data; S.form = null; location.hash = '#/dia/' + d;
  };
  root.onsubmit = async e => { e.preventDefault(); await guardarEntrada(); };
}
async function guardarEntrada() {
  collectForm();
  const f = S.form;
  if (!f.tipo_id) return alert('Escolhe o tipo de entrada.');
  const cs = camposDe(f.tipo_id);
  const valores = {};
  for (const c of cs) if (f.valores[c.chave] !== undefined) valores[c.chave] = f.valores[c.chave];
  const falta = cs.filter(c => c.obrigatorio && c.tipo_campo !== 'foto' && c.tipo_campo !== 'simnao' && (valores[c.chave] == null || valores[c.chave] === ''));
  if (falta.length) return alert('Falta preencher: ' + falta.map(c => c.nome).join(', '));
  const dia = await ensureDia(S.obraId, f.data);
  const antigo = get('entradas', f.id);
  const row = { ...(antigo || {}), id: f.id, obra_id: antigo?.obra_id || S.obraId, dia_id: dia.id, data: f.data, hora: f.hora, tipo_id: f.tipo_id, valores, zona_id: f.zona_id, tags: f.tags, texto: resumo(f.tipo_id, valores), deleted_at: null };
  if (antigo && antigo.obra_id !== S.obraId) row.dia_id = (await ensureDia(antigo.obra_id, f.data)).id;
  await save('entradas', row);
  for (const n of f.fotosNovas) {
    await idbPut('blobs', n.id, n.blob);
    urlCache.set(n.id, n.url);
    await save('fotos', { id: n.id, obra_id: row.obra_id, entrada_id: row.id, storage_path: `${S.uid}/${row.obra_id}/${n.id}.jpg`, tirada_em: n.tirada_em, lat: n.lat, lng: n.lng, largura: n.w, altura: n.h, _pendingUpload: true });
  }
  for (const id of f.fotosRemover) await remove('fotos', id);
  S.form = null;
  location.hash = '#/dia/' + row.data;
}

/* ---------------- vista: Diário (lista + pesquisa) ---------------- */
function viewDiario() {
  const main = $('#main');
  const ents = entradasObra();
  const q = S.q.trim().toLowerCase();
  let corpo;
  if (q) {
    const res = ents.filter(e => [e.texto, (e.tags || []).join(' '), e.zona_id ? caminho(e.zona_id) : '', get('tipos_entrada', e.tipo_id)?.nome, e.data].join(' ').toLowerCase().includes(q))
      .sort((a, b) => b.data.localeCompare(a.data));
    corpo = `<div class="sec">${res.length} resultado(s)</div>${res.slice(0, 300).map(e => cardEntrada(e, true)).join('') || '<div class="empty">Nada encontrado.</div>'}`;
  } else {
    const porDia = new Map();
    for (const e of ents) { const d = porDia.get(e.data) || { n: 0, f: 0, ents: [] }; d.n++; d.f += fotosDe(e.id).length; d.ents.push(e); porDia.set(e.data, d); }
    for (const d of alive('dias').filter(d => d.obra_id === S.obraId && (d.notas || d.meteorologia))) if (!porDia.has(d.data)) porDia.set(d.data, { n: 0, f: 0, ents: [] });
    const datas = [...porDia.keys()].sort().reverse();
    corpo = datas.length ? `<div class="card">${datas.map(dt => { const d = porDia.get(dt); const p = somaPapel(d.ents, 'pessoas'); return `<div class="list-item" data-d="${dt}"><b style="flex:1;text-transform:capitalize">${esc(fmtData(dt, { weekday: 'short', day: 'numeric', month: 'short', year: 'numeric' }))}</b><span class="muted">${d.n} entradas${d.f ? ' · ' + d.f + ' fotos' : ''}${p ? ' · ' + fmtN(p) + ' pess.' : ''}</span></div>`; }).join('')}</div>` : '<div class="empty">Ainda não há registos nesta obra.</div>';
  }
  main.innerHTML = `<h1 style="margin-bottom:12px">Diário</h1>
    <input type="search" id="q" placeholder="Pesquisar: sub, atividade, zona, #tag, texto…" value="${esc(S.q)}">
    ${corpo}`;
  const qi = $('#q');
  qi.oninput = () => { S.q = qi.value; const p = qi.selectionStart; viewDiario(); const n = $('#q'); n.focus(); n.setSelectionRange(p, p); };
  $$('[data-d]').forEach(el => (el.onclick = () => (location.hash = '#/dia/' + el.dataset.d)));
  $$('[data-ent]').forEach(el => (el.onclick = e => { if (e.target.tagName === 'IMG') return; location.hash = '#/entrada/' + el.dataset.ent; }));
  hydrate();
}

/* ---------------- vista: Relatórios ---------------- */
function calcRelatorio(mes) {
  const todas = entradasObra();
  const ents = todas.filter(e => e.data.startsWith(mes));
  const fimMes = mes + '-31';
  const out = [];
  for (const t of tiposOrd()) {
    const cs = camposDe(t.id);
    const somas = cs.filter(c => c.somar && c.tipo_campo === 'numero');
    if (!somas.length) continue;
    const cSub = cs.find(c => c.papel === 'subempreiteiro' || c.papel === 'fornecedor');
    const cAt = cs.find(c => c.papel === 'atividade');
    const cMat = cs.find(c => c.papel === 'material' || c.papel === 'equipamento');
    const g = new Map();
    for (const e of ents.filter(e => e.tipo_id === t.id)) {
      const v = e.valores || {};
      const sub = cSub ? valorLegivel(cSub, v[cSub.chave]) : '';
      const at = cAt ? nomeItem(v[cAt.chave]) : '';
      const mat = cMat ? valorLegivel(cMat, v[cMat.chave]) : '';
      for (const c of somas) {
        const n = num(v[c.chave]); if (n == null) continue;
        const un = c.papel === 'quantidade' ? unidadeDe(t.id, v) : c.papel === 'horas' ? 'h' : c.papel === 'pessoas' ? 'pessoas' : '';
        const key = [sub, at, mat, c.chave, un].join('|');
        let r = g.get(key);
        if (!r) { r = { sub, at, mat, campo: c.nome, papel: c.papel, un, total: 0, dias: new Set(), atId: cAt ? v[cAt.chave] : null, chave: c.chave }; g.set(key, r); }
        r.total += n; r.dias.add(e.data);
      }
    }
    for (const r of g.values()) {
      const item = get('itens_lista', r.atId);
      if (item?.quantidade_prevista) {
        r.previsto = num(item.quantidade_prevista);
        r.acumObra = todas.filter(e => e.tipo_id === t.id && e.data <= fimMes && e.valores?.[cAt.chave] === r.atId).reduce((s, e) => s + (num(e.valores?.[r.chave]) || 0), 0);
      }
    }
    if (g.size) out.push({ tipo: t, rows: [...g.values()].sort((a, b) => (a.sub + a.at + a.mat).localeCompare(b.sub + b.at + b.mat, 'pt')) });
  }
  return out;
}
function viewRelatorios() {
  if (!S.mes) S.mes = hoje().slice(0, 7);
  const main = $('#main');
  const rel = calcRelatorio(S.mes);
  main.innerHTML = `<div class="between wrap" style="margin-bottom:12px"><h1>Relatórios</h1>
      <input type="month" id="mes" value="${S.mes}" style="max-width:190px"></div>
    ${rel.length ? rel.map(sec => `<div class="sec">${esc(sec.tipo.nome)}</div><div class="card scroll"><table>
      <thead><tr><th>Sub / origem</th><th>Atividade / item</th><th class="n">Total no mês</th><th class="n">Dias</th><th class="n">Média/dia</th><th class="n">Previsto</th></tr></thead>
      <tbody>${sec.rows.map(r => `<tr><td>${esc(r.sub || '—')}</td><td>${esc(r.at || r.mat || r.campo)}</td>
        <td class="n"><b>${fmtN(r.total)} ${esc(r.un)}</b></td><td class="n">${r.dias.size}</td><td class="n">${fmtN(r.total / r.dias.size)}</td>
        <td class="n">${r.previsto ? `${fmtN(r.acumObra)} / ${fmtN(r.previsto)} (${fmtN((100 * r.acumObra) / r.previsto)}%)<div class="bar"><div style="width:${Math.min(100, (100 * r.acumObra) / r.previsto)}%"></div></div>` : '—'}</td></tr>`).join('')}</tbody></table></div>`).join('')
      : '<div class="empty">Sem valores para somar neste mês. Os relatórios usam os campos numéricos marcados como "Somar nos relatórios".</div>'}
    <div class="row wrap" style="margin-top:14px">
      <button class="btn" id="csv-rel">Exportar resumo (CSV/Excel)</button>
      <button class="btn" id="csv-ent">Exportar entradas do mês (CSV/Excel)</button>
    </div>
    <p class="muted" style="margin-top:14px">Para perguntas livres ("o que se passou a 02/12?"), pergunta ao Claude — ele lê estes dados diretamente.</p>`;
  $('#mes').onchange = e => { S.mes = e.target.value || S.mes; viewRelatorios(); };
  $('#csv-rel').onclick = () => {
    const linhas = [['Tipo', 'Sub/origem', 'Atividade/item', 'Campo', 'Total', 'Unidade', 'Dias', 'Previsto', 'Acumulado obra']];
    rel.forEach(s => s.rows.forEach(r => linhas.push([s.tipo.nome, r.sub, r.at || r.mat, r.campo, r.total, r.un, r.dias.size, r.previsto ?? '', r.acumObra ?? ''])));
    baixarCSV(`resumo_${S.mes}.csv`, linhas);
  };
  $('#csv-ent').onclick = () => {
    const linhas = [['Data', 'Hora', 'Tipo', 'Zona', 'Resumo', 'Tags', 'Fotos']];
    entradasObra().filter(e => e.data.startsWith(S.mes)).sort((a, b) => a.data.localeCompare(b.data))
      .forEach(e => linhas.push([e.data, e.hora || '', get('tipos_entrada', e.tipo_id)?.nome || '', e.zona_id ? caminho(e.zona_id) : '', e.texto || '', (e.tags || []).join(' '), fotosDe(e.id).length]));
    baixarCSV(`entradas_${S.mes}.csv`, linhas);
  };
}
function baixarCSV(nome, linhas) {
  const csv = '\uFEFF' + linhas.map(l => l.map(v => { const s = typeof v === 'number' ? String(v).replace('.', ',') : String(v ?? ''); return /[;"\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s; }).join(';')).join('\r\n');
  const a = document.createElement('a'); a.href = URL.createObjectURL(new Blob([csv], { type: 'text/csv;charset=utf-8' })); a.download = nome; a.click();
}

/* ---------------- vista: Configurar ---------------- */
function viewConfig() {
  const main = $('#main');
  const o = get('obras', S.obraId);
  main.innerHTML = `<h1 style="margin-bottom:4px">Configurar</h1>
    <p class="muted" style="margin-top:0">Tipos, campos e listas são editáveis. "Geral" vale para todas as obras; "só nesta obra" fica em ${esc(o?.nome || 'obra atual')}.</p>
    <div class="sec">Obras</div>
    <div class="card">${obras().map(x => `<div class="list-item" data-obra="${x.id}"><b style="flex:1">${esc(x.nome)}</b><span class="muted">${esc(x.codigo || '')}${x.ativa === false ? ' · inativa' : ''}${x.id === S.obraId ? ' · atual' : ''}</span></div>`).join('') || '<div class="muted">Sem obras.</div>'}</div>
    <button class="btn" id="nova-obra">+ Nova obra</button>
    <div class="sec">Tipos de entrada</div>
    <div class="card">${alive('tipos_entrada').filter(t => !t.obra_id || t.obra_id === S.obraId).sort(byOrdem).map(t => `<div class="list-item" data-tipo="${t.id}"><span style="flex:1">${tagTipo(t)}${t.ativo === false ? ' <span class="muted">(inativo)</span>' : ''}</span><span class="muted">${camposDe(t.id).length} campos${t.obra_id ? ' · só nesta obra' : ''}</span></div>`).join('') || '<div class="muted">A aguardar sincronização…</div>'}</div>
    <button class="btn" id="novo-tipo">+ Novo tipo</button>
    <div class="sec">Listas</div>
    <div class="card">${listasOrd().map(l => `<div class="list-item" data-lista="${l.id}"><b style="flex:1">${esc(l.nome)}</b><span class="muted">${itensDe(l.id).length} itens${l.hierarquica ? ' · níveis' : ''}${l.obra_id ? ' · só nesta obra' : ''}</span></div>`).join('')}</div>
    <button class="btn" id="nova-lista">+ Nova lista</button>
    <div class="sec">Conta e sincronização</div>
    <div class="card">
      <div class="between"><span>${esc(S.email || '')}</span><span class="muted">${S.pending} por sincronizar</span></div>
      ${S.syncError ? `<p class="err">${esc(S.syncError)}</p>` : ''}
      <div class="row wrap" style="margin-top:10px">
        <button class="btn dark" id="sync-now">Sincronizar agora</button>
        <button class="btn" id="resync">Recarregar tudo da nuvem</button>
        <button class="btn danger" id="logout">Terminar sessão</button>
      </div>
    </div>
    <p class="muted small">Diário de Obra · v1</p>`;
  $$('[data-obra]').forEach(el => (el.onclick = () => formObra(get('obras', el.dataset.obra))));
  $$('[data-tipo]').forEach(el => (el.onclick = () => (location.hash = '#/config/tipo/' + el.dataset.tipo)));
  $$('[data-lista]').forEach(el => (el.onclick = () => (location.hash = '#/config/lista/' + el.dataset.lista)));
  $('#nova-obra').onclick = () => formObra(null);
  $('#novo-tipo').onclick = () => formTipo(null);
  $('#nova-lista').onclick = () => formLista(null);
  $('#sync-now').onclick = () => sync();
  $('#resync').onclick = async () => {
    if (S.pending && !confirm(`Há ${S.pending} alterações por enviar. Vou tentar enviá-las primeiro. Continuar?`)) return;
    await sync();
    if (S.pending) return alert('Ainda há alterações por enviar — tenta com rede.');
    for (const t of TABLES) await idbDel('meta', 'pull_' + t);
    sync();
  };
  $('#logout').onclick = async () => {
    if (S.pending && !confirm(`Atenção: ${S.pending} alterações ainda não foram enviadas e serão perdidas. Terminar sessão?`)) return;
    await sb.auth.signOut(); await clearLocal(); location.hash = ''; location.reload();
  };
}
function viewLista(id) {
  const l = get('listas', id), main = $('#main');
  if (!l || l.deleted_at) { main.innerHTML = '<div class="empty">Lista não encontrada.</div>'; return; }
  let items = itensDe(id);
  const inativos = alive('itens_lista').filter(i => i.lista_id === id && i.ativo === false && (!i.obra_id || i.obra_id === S.obraId));
  if (l.hierarquica) items = items.map(i => [i, caminho(i.id)]).sort((a, b) => a[1].localeCompare(b[1], 'pt')).map(x => x[0]);
  const linha = i => `<div class="list-item" data-it="${i.id}"><span style="flex:1;${l.hierarquica ? `padding-left:${profundidade(i) * 18}px` : ''}">${esc(i.nome)}${i.ativo === false ? ' <span class="muted">(inativo)</span>' : ''}</span>
    <span class="muted">${esc(i.unidade || '')}${i.quantidade_prevista ? ' · prev. ' + fmtN(i.quantidade_prevista) : ''}${i.obra_id ? ' · esta obra' : ''}</span></div>`;
  main.innerHTML = `<a href="#/config" class="muted">‹ Configurar</a>
    <div class="between" style="margin:8px 0 12px"><h1>${esc(l.nome)}</h1><button class="btn sm" id="ed">Editar lista</button></div>
    <div class="card">${items.map(linha).join('') || '<div class="muted">Sem itens.</div>'}</div>
    <button class="btn primary" id="novo">+ Novo item</button>
    ${inativos.length ? `<div class="sec">Inativos</div><div class="card">${inativos.map(linha).join('')}</div>` : ''}`;
  $('#ed').onclick = () => formLista(l);
  $('#novo').onclick = () => formItem(l, null);
  $$('[data-it]').forEach(el => (el.onclick = () => formItem(l, get('itens_lista', el.dataset.it))));
}
function viewTipo(id) {
  const t = get('tipos_entrada', id), main = $('#main');
  if (!t || t.deleted_at) { main.innerHTML = '<div class="empty">Tipo não encontrado.</div>'; return; }
  const cs = camposDe(id);
  const nomeTipoCampo = k => (TIPOS_CAMPO.find(x => x[0] === k) || [k, k])[1];
  main.innerHTML = `<a href="#/config" class="muted">‹ Configurar</a>
    <div class="between" style="margin:8px 0 12px"><h1>${tagTipo(t)}</h1><button class="btn sm" id="ed">Editar tipo</button></div>
    <div class="sec">Campos</div>
    <div class="card">${cs.map((c, i) => `<div class="list-item"><span style="flex:1" data-c="${c.id}"><b>${esc(c.nome)}</b>${c.obrigatorio ? ' *' : ''}<br><span class="muted">${esc(nomeTipoCampo(c.tipo_campo))}${c.lista_id ? ' · ' + esc(get('listas', c.lista_id)?.nome || '?') : ''}${c.papel ? ' · ' + esc(c.papel) : ''}${c.somar ? ' · soma' : ''}</span></span>
      <button class="btn icon sm" data-up="${i}" aria-label="Subir" ${i === 0 ? 'disabled' : ''}>↑</button><button class="btn icon sm" data-dn="${i}" aria-label="Descer" ${i === cs.length - 1 ? 'disabled' : ''}>↓</button></div>`).join('') || '<div class="muted">Sem campos.</div>'}</div>
    <button class="btn primary" id="novo">+ Novo campo</button>
    <p class="muted">A zona, a data, a hora e as tags existem sempre em todos os tipos.</p>`;
  $('#ed').onclick = () => formTipo(t);
  $('#novo').onclick = () => formCampo(t, null);
  $$('[data-c]').forEach(el => (el.onclick = () => formCampo(t, get('campos', el.dataset.c))));
  const mover = async (i, d) => {
    const arr = [...cs]; const [x] = arr.splice(i, 1); arr.splice(i + d, 0, x);
    for (let k = 0; k < arr.length; k++) if (arr[k].ordem !== k + 1) { arr[k] = { ...arr[k], ordem: k + 1 }; await save('campos', arr[k]); }
    viewTipo(id);
  };
  $$('[data-up]').forEach(b => (b.onclick = () => mover(+b.dataset.up, -1)));
  $$('[data-dn]').forEach(b => (b.onclick = () => mover(+b.dataset.dn, 1)));
}

/* ---------------- login e arranque ---------------- */
function renderLogin(msg) {
  $('#top').innerHTML = '<span class="brand">Diário de Obra</span>';
  $('#nav').innerHTML = '';
  $('#main').innerHTML = `<form class="login" id="lf"><h1 style="margin-bottom:6px">Entrar</h1><p class="muted">Usa o email e a password criados no Supabase.</p>
    <label class="fld"><span class="lab">Email</span><input type="email" id="em" autocomplete="username" required></label>
    <label class="fld"><span class="lab">Password</span><input type="password" id="pw" autocomplete="current-password" required></label>
    ${msg ? `<p class="err">${esc(msg)}</p>` : ''}
    <button class="btn primary" style="width:100%">Entrar</button>
    ${navigator.onLine ? '' : '<p class="err">Sem rede: o primeiro login precisa de internet.</p>'}</form>`;
  $('#lf').onsubmit = async e => {
    e.preventDefault();
    const { data, error } = await sb.auth.signInWithPassword({ email: $('#em').value.trim(), password: $('#pw').value });
    if (error) return renderLogin(error.message === 'Invalid login credentials' ? 'Email ou password errados.' : error.message);
    await afterLogin(data.user);
  };
}
async function afterLogin(user) {
  const prev = await idbGet('meta', 'uid');
  if (prev && prev !== user.id) await clearLocal();
  await idbPut('meta', 'uid', user.id);
  await idbPut('meta', 'email', user.email || '');
  S.uid = user.id; S.email = user.email;
  await loadLocal();
  pickObra();
  if (!S.started) {
    S.started = true;
    window.addEventListener('hashchange', render);
    window.addEventListener('online', () => sync());
    window.addEventListener('offline', updateStatus);
    document.addEventListener('visibilitychange', () => { if (!document.hidden) sync(); });
    setInterval(() => sync(), 60000);
  }
  if (!location.hash || location.hash === '#') location.hash = '#/dia/' + hoje();
  render();
  sync();
}
async function start() {
  idb = await openDB();
  if ('serviceWorker' in navigator) navigator.serviceWorker.register('./sw.js').catch(() => {});
  if (navigator.storage?.persist) navigator.storage.persist().catch(() => {});
  let session = null;
  try { session = (await sb.auth.getSession()).data.session; } catch {}
  if (session) return afterLogin(session.user);
  const uid = await idbGet('meta', 'uid');
  if (uid && !navigator.onLine) return afterLogin({ id: uid, email: await idbGet('meta', 'email') });
  renderLogin();
}
start().catch(e => { $('#main').innerHTML = `<div class="empty err">Erro ao arrancar: ${esc(e.message)}</div>`; });
