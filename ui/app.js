import { html, render, useState, useEffect, useRef, useMemo } from '/preact.js'

// ---------- helpers ----------
let tz = 'UTC'
const STATES = { success: 'Success', failed: 'Failed', running: 'Running', queued: 'Queued', up_for_retry: 'Waiting to retry', upstream_failed: 'Upstream failed', skipped: 'Skipped', pending: 'Not started' }
const fmt = (ms, opts) => ms == null ? '' : new Intl.DateTimeFormat('sv-SE', { timeZone: tz, ...(opts || { dateStyle: 'short', timeStyle: 'medium' }) }).format(ms)
const clock = ms => fmt(ms, { hour: '2-digit', minute: '2-digit' })
const dayOf = ms => fmt(ms, { dateStyle: 'short' })
const dur = ms => {
  if (ms == null) return ''
  if (ms < 10000) return (ms / 1000).toFixed(1) + 's'
  const s = Math.round(ms / 1000), h = Math.floor(s / 3600), m = Math.floor(s / 60) % 60
  return h ? `${h}h ${m}m` : m ? `${m}m ${s % 60}s` : `${s}s`
}
const ago = (ms, now) => {
  const d = Math.abs(ms - now) / 1000
  const t = d < 60 ? `${Math.round(d)}s` : d < 3600 ? `${Math.round(d / 60)}m` : d < 172800 ? `${Math.round(d / 3600)}h` : `${Math.round(d / 86400)}d`
  return ms > now ? `in ${t}` : `${t} ago`
}
const took = (x, now) => x?.started_at ? (x.ended_at || now) - x.started_at : null
const compact = n => n >= 10000 ? new Intl.NumberFormat('en', { notation: 'compact' }).format(n) : String(n)
const enc = encodeURIComponent
const plural = (n, w) => `${n} ${w}${n === 1 ? '' : 's'}`

async function api(url, method = 'GET', body) {
  const r = await fetch('/api' + url, method === 'GET' ? {} : { method, headers: { 'x-cronflow': '1', 'content-type': 'application/json' }, body: JSON.stringify(body || {}) })
  const text = await r.text()
  let data
  try { data = JSON.parse(text) } catch { throw Error(text || r.statusText) }
  if (!r.ok) throw Error(data.error)
  return data
}

/** Polls `url`. `every` may be a function of the latest data; 0 stops polling. */
function useApi(url, every = 5000) {
  const [state, set] = useState({}), last = useRef(''), tick = useRef()
  useEffect(() => {
    let timer, dead = false
    const load = async () => {
      clearTimeout(timer)
      let data
      try {
        data = await api(url)
        if (data.timezone) tz = data.timezone
        const text = url + JSON.stringify({ ...data, now: 0 })
        if (!dead && text !== last.current) { last.current = text; set({ url, data }) }
      } catch (e) { last.current = ''; if (!dead) set(s => ({ ...s, url, error: e.message })) }
      const ms = typeof every === 'function' ? every(data) : every
      if (!dead && ms) timer = setTimeout(load, ms)
    }
    tick.current = load
    load()
    return () => { dead = true; clearTimeout(timer) }
  }, [url, typeof every === 'function' ? 0 : every])
  return { data: state.data, error: state.url === url ? state.error : null, reload: () => tick.current?.() }
}

let toast = () => {}, openDialog = () => {}
/** Runs an action, reports the outcome, returns whether it worked. */
async function act(fn, done) {
  try { await fn(); if (done) toast(done); return true } catch (e) { toast(e.message, true); return false }
}

const useHash = () => {
  const read = () => {
    const [path, q] = location.hash.slice(1).split('?')
    return { path: (path || '/').split('/').slice(1).map(decodeURIComponent), q: Object.fromEntries(new URLSearchParams(q)) }
  }
  const [h, set] = useState(read)
  useEffect(() => { const f = () => set(read()); addEventListener('hashchange', f); return () => removeEventListener('hashchange', f) }, [])
  return h
}
const link = (job, q) => {
  const p = new URLSearchParams(Object.entries(q || {}).filter(([, v]) => v))
  return `#/job/${enc(job)}${p.size ? '?' + p : ''}`
}
const onEnter = f => e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); f() } }

// One tooltip for anything with data-tip.
const tip = document.getElementById('tip')
const showTip = e => {
  const el = e.target.closest?.('[data-tip]')
  tip.hidden = !el
  if (!el) return
  tip.textContent = el.dataset.tip
  const r = el.getBoundingClientRect(), x = e.type === 'focusin' ? r.left + r.width / 2 : e.clientX, y = e.type === 'focusin' ? r.bottom : e.clientY
  tip.style.left = Math.max(8, Math.min(x + 12, innerWidth - tip.offsetWidth - 8)) + 'px'
  tip.style.top = (y + 18 + tip.offsetHeight > innerHeight ? y - tip.offsetHeight - 10 : y + 18) + 'px'
}
for (const ev of ['mousemove', 'focusin']) addEventListener(ev, showTip)
for (const ev of ['focusout', 'hashchange', 'mousedown']) addEventListener(ev, () => { tip.hidden = true })

// ---------- small components ----------
const Sq = ({ s }) => html`<span class="sq ${s}" aria-hidden="true"></span>`
const State = ({ s }) => html`<span class="state"><${Sq} s=${s} />${STATES[s] || s}</span>`
const Icon = ({ d }) => html`<svg width="16" height="16" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d=${d} /></svg>`
const PLAY = 'M5 3.2v9.6l7.5-4.8z', TRASH = 'M3 4.5h10M6.5 4V2.7h3V4M4.5 4.5l.6 8.8h5.8l.6-8.8M6.8 7v4M9.2 7v4'
const Empty = ({ title, children }) => html`<div class="empty"><b>${title}</b>${children}</div>`
const Loading = ({ error }) => error ? html`<${Empty} title="Could not load this page">${error}<//>` : html`<div class="empty">Loading</div>`
const KV = ({ items }) => html`<dl class="kv">${items.filter(i => i && i[1] != null && i[1] !== '').map(([k, v]) => html`<dt>${k}</dt><dd>${v}</dd>`)}</dl>`
const When = ({ ms, now, href }) => html`<td class="when">${ms ? html`${href ? html`<a class="link" href=${href}>${fmt(ms)}</a>` : fmt(ms)}<small>${ago(ms, now)}</small>` : ''}</td>`

const PAGE = 50 // keep in step with PAGE_SIZE in src/web.rs
/** Page number that goes back to the first page when any of `keys` changes. */
function usePage(...keys) {
  const [page, set] = useState(0)
  useEffect(() => set(0), keys)
  return [page, set]
}
const slice = (rows, page) => rows.slice(page * PAGE, (page + 1) * PAGE)
function Pager({ page, total, set }) {
  const last = Math.max(0, Math.ceil(total / PAGE) - 1)
  useEffect(() => { if (page > last) set(last) }, [page, last])
  if (!last) return null
  const go = d => e => { set(p => Math.min(last, Math.max(0, p + d))); e.currentTarget.closest('.panel, main').scrollIntoView() }
  return html`<nav class="row pager" aria-label="Pages"><span class="muted push">${page * PAGE + 1} to ${Math.min(total, (page + 1) * PAGE)} of ${total}</span>
    <button class="btn" disabled=${page === 0} onClick=${go(-1)}>Previous</button><button class="btn" disabled=${page >= last} onClick=${go(1)}>Next</button></nav>`
}

function Dialog() {
  const [d, set] = useState(null), ref = useRef(), [busy, setBusy] = useState(false)
  openDialog = set
  useEffect(() => { if (d) ref.current.showModal() }, [d])
  if (!d) return null
  const submit = async e => {
    e.preventDefault()
    setBusy(true)
    const ok = await d.submit?.(Object.fromEntries(new FormData(e.target)))
    setBusy(false)
    if (ok !== false) ref.current?.close()
  }
  return html`<dialog ref=${ref} onClose=${() => set(null)} aria-labelledby="dlg"><form onSubmit=${submit}>
    <h2 id="dlg">${d.title}</h2>${d.body}
    <div class="row"><button type="button" class="btn" onClick=${() => ref.current.close()}>${d.submit ? 'Cancel' : 'Close'}</button>
      ${d.submit && html`<button class="btn ${d.danger ? 'danger' : 'primary'}" disabled=${busy}>${d.action}</button>`}</div>
  </form></dialog>`
}

function Toast() {
  const [t, set] = useState(null), timer = useRef()
  toast = (text, bad) => { clearTimeout(timer.current); set({ text, bad }); timer.current = setTimeout(() => set(null), bad ? 7000 : 3000) }
  return html`<div role="status" aria-live="polite">${t && html`<div class="toast ${t.bad ? 'bad' : ''}" popover="manual" ref=${el => { if (el && !el.matches(':popover-open')) el.showPopover() }}>${t.text}</div>`}</div>`
}

// ---------- home ----------
function Day({ d, now }) {
  const BIN = 600000, start = Math.floor(now / BIN) * BIN - 72 * BIN
  const cols = useMemo(() => {
    const c = Array.from({ length: 144 }, () => [])
    const put = (ms, state, job, id) => c[Math.floor((ms - start) / BIN)]?.push({ state, job, id })
    d.past.forEach(r => put(r.logical_date, r.state, r.job_id, r.id))
    d.upcoming.forEach(([job, ms]) => put(ms, 'planned', job))
    const rank = s => s === 'failed' ? 0 : s === 'running' ? 1 : s === 'planned' ? 3 : 2
    c.forEach(x => x.sort((a, b) => rank(a.state) - rank(b.state)))
    return c
  }, [d, start])
  const failed = d.past.filter(r => r.state === 'failed').length
  // The current 10 minutes are still open, so "now" sits at their right edge.
  const hours = cols.map((_, i) => i).filter(i => i > 2 && i < 142 && Math.abs(i - 73) > 5 && /[02468]:00$/.test(clock(start + i * BIN)))
  const text = c => c.slice(0, 10).map(r => `${r.job}: ${r.state === 'planned' ? 'planned' : STATES[r.state].toLowerCase()}`).join('\n') + (c.length > 10 ? `\nand ${c.length - 10} more` : '')
  return html`<section class="panel day" aria-label="Runs in the last and next 12 hours">
    <div class="row"><h2>12 hours back, 12 hours ahead</h2>
      <span class="muted push">${plural(d.past.length, 'run')}, ${failed} failed, ${d.upcoming.length} planned</span></div>
    <div class="blocks">${cols.map((c, i) => html`<div key=${i} data-tip=${c.length ? `${clock(start + i * BIN)}\n${text(c)}` : null}>
      ${c.slice(0, 8).map(r => r.id ? html`<a href=${link(r.job, { run: r.id })} tabindex="-1"><i class=${r.state}></i></a>` : html`<i class="planned"></i>`)}</div>`)}
      <span class="nowline" style="left:${73 / 1.44}%"></span></div>
    <div class="hours">${hours.map(i => html`<span style="left:${i / 1.44}%">${clock(start + i * BIN)}</span>`)}<span class="n" style="left:${73 / 1.44}%">now</span></div>
  </section>`
}

const Counts = ({ of, order }) => order.filter(s => of?.[s]).map(s => html`<span class="count ${s}" data-tip="${of[s]} ${STATES[s].toLowerCase()}">${compact(of[s])}</span>`)

function Home() {
  const [auto, setAuto] = useState(localStorage.auto !== 'off')
  const { data: d, error, reload } = useApi('/jobs', auto ? 5000 : 0)
  const [show, setShow] = useState('all'), [text, setText] = useState(''), [tag, setTag] = useState(''), [sort, setSort] = useState(['id', 1])
  const [page, setPage] = usePage(show, text, tag, sort)
  if (!d) return html`<${Loading} error=${error} />`
  const now = Date.now()
  const kinds = {
    all: ['All', () => true], active: ['Active', j => !j.paused], paused: ['Paused', j => j.paused],
    running: ['Running', j => j.counts.running || j.counts.queued], failed: ['Last run failed', j => j.last?.state === 'failed'],
  }
  const tags = [...new Set(d.jobs.flatMap(j => j.tags))].sort()
  const val = j => ({ id: j.id, owner: j.owner, last: j.last?.logical_date || 0, next: j.next_run || Infinity })[sort[0]]
  const jobs = d.jobs.filter(j => kinds[show][1](j) && (!tag || j.tags.includes(tag)) && (j.id + j.description).toLowerCase().includes(text.toLowerCase()))
    .sort((a, b) => (val(a) > val(b) ? 1 : val(a) < val(b) ? -1 : 0) * sort[1])
  const Th = ({ k, children }) => html`<th aria-sort=${sort[0] === k ? (sort[1] > 0 ? 'ascending' : 'descending') : null}><button onClick=${() => setSort([k, sort[0] === k ? -sort[1] : 1])}>${children} ${sort[0] === k ? (sort[1] > 0 ? '↑' : '↓') : '↕'}</button></th>`
  const pause = (j, on) => act(() => api(`/jobs/${enc(j.id)}/pause`, 'POST', { paused: !on }), on ? `${j.id} is active` : `${j.id} is paused`).then(reload)
  return html`<main>
    ${Object.entries(d.errors).map(([f, e]) => html`<div class="banner" role="alert"><b>${f} has an error</b><pre>${e}</pre></div>`)}
    ${d.jobs.length > 0 && html`<${Day} d=${d} now=${now} />`}
    <div class="row" style="margin-bottom:14px">
      <h1 style="margin-right:8px">Jobs</h1>
      <div class="seg">${Object.entries(kinds).map(([k, [name, f]]) => html`<button aria-pressed=${show === k} onClick=${() => setShow(k)}>${name}<b>${d.jobs.filter(f).length}</b></button>`)}</div>
      ${tags.length > 0 && html`<select class="input" aria-label="Filter by tag" value=${tag} onChange=${e => setTag(e.target.value)}><option value="">All tags</option>${tags.map(t => html`<option>${t}</option>`)}</select>`}
      <input class="input" type="search" placeholder="Search jobs" aria-label="Search jobs" value=${text} onInput=${e => setText(e.target.value)} />
      <label class="check push"><input type="checkbox" class="switch" checked=${auto} onChange=${e => { setAuto(e.target.checked); localStorage.auto = e.target.checked ? 'on' : 'off' }} />Auto-refresh</label>
      <button class="btn" onClick=${reload}>Refresh</button>
    </div>
    <div class="panel scroll">${!d.jobs.length ? html`<${Empty} title="No jobs yet">Add a file such as <code>jobs/my_job.yaml</code>. It shows up here within a few seconds.<//>` : !jobs.length ? html`<${Empty} title="No jobs match">Change the filters or the search text.<//>` : html`<table>
      <thead><tr><th><span data-tip="Switch a job off to stop its schedule">On</span></th><${Th} k="id">Job<//><${Th} k="owner">Owner<//><th>Runs</th><th>Schedule</th><${Th} k="last">Last run<//><${Th} k="next">Next run<//><th>Tasks in last run</th><th>Actions</th></tr></thead>
      <tbody>${slice(jobs, page).map(j => html`<tr key=${j.id}>
        <td><input type="checkbox" class="switch" checked=${!j.paused} aria-label="${j.id} active" onChange=${e => pause(j, e.target.checked)} /></td>
        <td><a class="jobname" href=${link(j.id)}>${j.id}</a> ${j.tags.map(t => html` <button class="chip" onClick=${() => setTag(t)}>${t}</button>`)}<br /><small class="muted">${j.description}</small></td>
        <td>${j.owner}</td>
        <td style="white-space:nowrap"><${Counts} of=${j.counts} order=${['queued', 'running', 'success', 'failed']} /></td>
        <td>${j.schedule ? html`<span class="chip mono" data-tip="${j.schedule_text}\n${j.timezone}">${j.schedule}</span>` : html`<span class="muted">Manual</span>`}</td>
        <${When} ms=${j.last?.logical_date} now=${now} href=${j.last && link(j.id, { run: j.last.id })} />
        <${When} ms=${j.next_run} now=${now} />
        <td style="white-space:nowrap"><${Counts} of=${j.last?.tasks} order=${Object.keys(STATES)} /></td>
        <td style="white-space:nowrap">
          <button class="btn icon" aria-label="Trigger ${j.id}" data-tip="Trigger now" onClick=${() => act(() => api(`/jobs/${enc(j.id)}/trigger`, 'POST'), `${j.id} triggered`).then(reload)}><${Icon} d=${PLAY} /></button>${' '}
          <button class="btn icon danger" aria-label="Delete history of ${j.id}" data-tip="Delete history" onClick=${() => deleteHistory(j.id, reload)}><${Icon} d=${TRASH} /></button></td>
      </tr>`)}</tbody></table>`}</div>
    <${Pager} page=${page} total=${jobs.length} set=${setPage} />
  </main>`
}

const deleteHistory = (id, then) => openDialog({
  title: `Delete history of ${id}?`, action: 'Delete history', danger: true,
  body: html`<p>This removes all runs, logs and XComs of this job. It cannot be undone. The job file stays, so the job keeps running on schedule.</p>`,
  submit: () => act(() => api(`/jobs/${enc(id)}`, 'DELETE'), 'History deleted').then(ok => { then(); return ok }),
})

// ---------- job page ----------
function JobPage({ id, q }) {
  const [f, setF] = useState({ limit: 25, state: '', kind: '', before: '' })
  const params = new URLSearchParams({ limit: f.limit, state: f.state, kind: f.kind, run: q.run || 0 })
  if (f.before) params.set('before', new Date(f.before + 'T23:59:59.999').getTime())
  const { data: d, error, reload } = useApi(`/jobs/${enc(id)}?${params}`, d => d?.runs?.some(r => r.state === 'running' || r.state === 'queued') ? 1500 : 5000)
  if (!d || d.job.id !== id) return html`<${Loading} error=${error} />`
  const now = Date.now(), { job, runs } = d
  const ti = {}
  d.tasks.forEach(t => { (ti[t.run_id] ||= {})[t.task_id] = t })
  const run = runs.find(r => r.id == q.run), task = job.tasks.find(t => t.id === q.task)
  const go = x => { location.hash = link(id, { ...q, ...x }) }
  const trigger = () => openDialog({
    title: `Trigger ${id}`, action: 'Trigger',
    body: html`<label class="f">Config as JSON (optional)<textarea class="input mono" name="conf" placeholder='{"date": "2026-01-31"}'></textarea></label><p class="muted">Tasks read it from the CRONFLOW_CONF environment variable.</p>`,
    submit: v => act(async () => {
      let conf = null
      if (v.conf.trim()) try { conf = JSON.parse(v.conf) } catch { throw Error('Config is not valid JSON') }
      const r = await api(`/jobs/${enc(id)}/trigger`, 'POST', { conf })
      go({ run: r.run, task: null, tab: null })
    }, 'Triggered'),
  })
  return html`<main>
    <div class="row">
      <input type="checkbox" class="switch" checked=${!d.paused} aria-label="Active" onChange=${e => act(() => api(`/jobs/${enc(id)}/pause`, 'POST', { paused: !e.target.checked }), e.target.checked ? 'Job is active' : 'Job is paused').then(reload)} />
      <h1>${id}</h1>
      ${job.schedule ? html`<span class="chip mono" data-tip="${job.schedule_text}\n${job.timezone}">${job.schedule}</span>` : html`<span class="chip">Manual</span>`}
      <span class="muted">${d.paused ? 'Paused' : d.next_run ? `Next run ${fmt(d.next_run)}, ${ago(d.next_run, now)}` : ''}</span>
      <span class="push row"><button class="btn primary" onClick=${trigger}>Trigger</button><button class="btn danger" onClick=${() => deleteHistory(id, () => { go({ run: null, task: null }); reload() })}>Delete history</button></span>
    </div>
    ${job.description && html`<p class="muted" style="margin-top:4px">${job.description}</p>`}
    <div class="row" style="margin-top:16px">
      <label class="check">Up to <input class="input" type="date" value=${f.before} onInput=${e => setF({ ...f, before: e.target.value })} /></label>
      <select class="input" aria-label="Run type" value=${f.kind} onChange=${e => setF({ ...f, kind: e.target.value })}><option value="">All run types</option><option value="scheduled">Scheduled</option><option value="manual">Manual</option></select>
      <select class="input" aria-label="Run state" value=${f.state} onChange=${e => setF({ ...f, state: e.target.value })}><option value="">All run states</option>${['success', 'failed', 'running', 'queued'].map(s => html`<option value=${s}>${STATES[s]}</option>`)}</select>
      <select class="input" aria-label="Number of runs" value=${f.limit} onChange=${e => setF({ ...f, limit: +e.target.value })}>${[25, 50, 100, 365].map(n => html`<option value=${n}>${n} runs</option>`)}</select>
      ${(f.before || f.kind || f.state) && html`<button class="btn" onClick=${() => setF({ ...f, before: '', kind: '', state: '' })}>Clear filters</button>`}
    </div>
    <div class="job">
      <${Grid} ...${{ job, runs, ti, run, task, go, now }} />
      <${Detail} ...${{ job, runs, ti, run, task, go, now, reload, q, setBefore: before => setF({ ...f, before }) }} />
    </div>
  </main>`
}

function Grid({ job, runs, ti, run, task, go, now }) {
  const box = useRef(), newest = runs.at(-1)?.id
  useEffect(() => { if (box.current) box.current.scrollLeft = 1e6 }, [newest, runs.length])
  const max = Math.max(1000, ...runs.map(r => took(r, now) || 0))
  const last = run || runs.at(-1)
  if (!runs.length) return html`<div class="panel gridpanel"><${Empty} title="No runs to show">Trigger the job, or wait for its next slot.<//></div>`
  return html`<div class="panel gridpanel"><div class="runs" ref=${box}><table>
    <thead><tr><th class="name axis"><div><span>${dur(max)}</span><span>${dur(max / 2)}</span><span>0</span></div></th>
      ${runs.map(r => html`<td key=${r.id} class=${run?.id === r.id ? 'on' : ''}><button class="tall" aria-label="Run ${fmt(r.logical_date)}, ${STATES[r.state]}" aria-current=${run?.id === r.id && !task ? 'true' : null}
        data-tip="${fmt(r.logical_date)}\n${STATES[r.state]}${took(r, now) != null ? ', ' + dur(took(r, now)) : ''}\n${r.kind}" onClick=${() => go({ run: r.id, task: null, tab: null })}>
        <span class="dur ${r.state}" style="height:${(took(r, now) || 0) / max * 94}px"></span></button></td>`)}</tr></thead>
    <tbody>${job.tasks.map(t => html`<tr key=${t.id}><th class="name" scope="row"><button title=${t.id} aria-current=${task?.id === t.id ? 'true' : null} onClick=${() => go({ run: last.id, task: t.id })}>${t.id}</button></th>
      ${runs.map(r => {
        const x = ti[r.id]?.[t.id], on = run?.id === r.id
        return html`<td key=${r.id} class=${on ? 'on' : ''}>${x && html`<button aria-label="${t.id}, ${fmt(r.logical_date)}, ${STATES[x.state]}" aria-current=${on && task?.id === t.id ? 'true' : null}
          data-tip="${t.id}\n${fmt(r.logical_date)}\n${STATES[x.state]}${took(x, now) != null ? ', ' + dur(took(x, now)) : ''}" onClick=${() => go({ run: r.id, task: t.id })}><${Sq} s=${x.state} /></button>`}</td>`
      })}</tr>`)}</tbody></table></div>
    <div class="legend">${Object.keys(STATES).map(s => html`<span class="state"><${Sq} s=${s} />${STATES[s]}</span>`)}</div></div>`
}

function Detail(p) {
  const { job, runs, ti, run, task, go, now, reload, q } = p
  const inst = run && task && ti[run.id]?.[task.id]
  const tabs = {
    details: ['Details', Details], graph: ['Graph', Graph], gantt: ['Gantt', Gantt], code: ['Code', Code], events: ['Event log', JobEvents],
    ...(inst ? { logs: ['Logs', Logs], xcom: ['XCom', TaskXcom] } : { runs: ['Run duration', RunDuration] }),
    tasks: ['Task duration', TaskDuration], ...(!run && { calendar: ['Calendar', Calendar] }),
  }
  const tab = tabs[q.tab] ? q.tab : 'details', View = tabs[tab][1]
  const what = task ? task.id : 'this run'
  const mark = state => openDialog({
    title: `Mark ${what} as ${state}?`, action: `Mark as ${state}`, danger: state === 'failed',
    body: html`<p>${task ? (state === 'success' ? 'Tasks that were blocked by it will start.' : 'If it is running, it will be stopped.') : state === 'success' ? 'Every task in the run becomes successful. Running tasks are stopped.' : 'Running tasks are stopped and the rest is skipped.'}</p>`,
    submit: () => act(() => api(`/runs/${run.id}/mark`, 'POST', { task: task?.id, state }), `Marked as ${state}`).then(ok => { reload(); return ok }),
  })
  const clear = () => {
    const down = []
    const walk = id => job.tasks.forEach(t => { if (t.deps.includes(id) && !down.includes(t.id)) { down.push(t.id); walk(t.id) } })
    if (task) walk(task.id)
    openDialog({
      title: `Clear ${what} and run it again?`, action: 'Clear and run',
      body: task ? down.length ? html`<label class="check"><input type="checkbox" name="downstream" checked />Also clear the ${plural(down.length, 'task')} after it</label><ul>${down.map(t => html`<li>${t}</li>`)}</ul>` : html`<p>No other tasks depend on it.</p>`
        : html`<p>All ${job.tasks.length} tasks start over.</p>`,
      submit: v => act(() => api(`/runs/${run.id}/clear`, 'POST', { task: task?.id, downstream: !!v.downstream }), 'Cleared').then(ok => { reload(); return ok }),
    })
  }
  return html`<div class="panel">
    <div class="head row"><div class="crumbs"><a class="link" href=${link(job.id, { tab: q.tab })}>${job.id}</a>
      ${run && html`<a class="link" href=${link(job.id, { run: run.id, tab: q.tab })}>${fmt(run.logical_date)}</a>`}${run && task && html`<span>${task.id}</span>`}</div>
      ${run && html`<span class="push row"><button class="btn primary" onClick=${clear}>${task ? 'Clear task' : 'Clear run'}</button><button class="btn" onClick=${() => mark('success')}>Mark success</button><button class="btn" onClick=${() => mark('failed')}>Mark failed</button></span>`}</div>
    <nav class="tabs" aria-label="Job views">${Object.entries(tabs).map(([k, [name]]) => html`<a href=${link(job.id, { ...q, tab: k })} aria-current=${tab === k ? 'page' : null}>${name}</a>`)}</nav>
    <div class="body"><${View} ...${p} inst=${inst} key=${tab} /></div></div>`
}

function Details({ job, runs, run, task, inst, now }) {
  if (task && inst) return html`<${KV} items=${[
    ['Status', html`<${State} s=${inst.state} />`], ['Command', html`<pre>${task.run.trim()}</pre>`], ['Attempt', inst.try ? `${inst.try}` : 'Not started'], ['Exit code', inst.exit_code],
    ['Duration', dur(took(inst, now))], ['Started', fmt(inst.started_at)], ['Ended', fmt(inst.ended_at)], ['Next attempt', inst.state === 'up_for_retry' ? fmt(inst.retry_at) : null],
    ['Depends on', task.deps.join(', ')], ['Trigger rule', task.rule], ['Retries', `${task.retries}${task.retries ? `, ${dur(task.retry_delay * 1000)} apart` : ''}`], ['Timeout', task.timeout ? dur(task.timeout * 1000) : 'None'],
  ]} />`
  if (run) return html`<${KV} items=${[
    ['Status', html`<${State} s=${run.state} />`], ['Run ID', run.id], ['Type', run.kind === 'manual' ? 'Manual' : 'Scheduled'], ['Logical date', fmt(run.logical_date)],
    ['Duration', dur(took(run, now))], ['Queued', fmt(run.queued_at)], ['Started', fmt(run.started_at)], ['Ended', fmt(run.ended_at)], ['Config', run.conf && html`<pre>${JSON.stringify(JSON.parse(run.conf), null, 2)}</pre>`],
  ]} />`
  const n = s => runs.filter(r => r.state === s).length, ds = runs.filter(r => r.ended_at && r.started_at).map(r => took(r)), last = runs.at(-1)
  return html`<section><h2>Shown runs</h2><${KV} items=${[
    ['Last run', last && html`<${State} s=${last.state} />`], ['Succeeded', `${n('success')} of ${runs.length}`], ['Failed', n('failed')],
    ['Average duration', ds.length ? dur(ds.reduce((a, b) => a + b, 0) / ds.length) : null], ['Longest', ds.length ? dur(Math.max(...ds)) : null]]} /></section>
  <section><h2>Job</h2><${KV} items=${[
    ['Schedule', job.schedule ? `${job.schedule_text} (${job.timezone})` : 'Manual only'], ['Owner', job.owner], ['Tags', job.tags.join(', ')], ['Tasks', job.tasks.length],
    ['Runs at the same time', job.max_active_runs], ['Catch up missed runs', job.catchup ? 'Yes' : 'Only the latest'], ['File', html`<code>${job.path}</code>`]]} /></section>`
}

const Code = ({ job }) => html`<p class="muted mono" style="margin-bottom:10px">${job.path}</p><pre class="code">${job.yaml}</pre>`

/** Layered left-to-right layout. Edges that skip layers get invisible stops so they never run behind a node. */
function layout(tasks) {
  const by = Object.fromEntries(tasks.map(t => [t.id, t])), depth = {}
  const level = id => depth[id] ??= by[id].deps.length ? 1 + Math.max(...by[id].deps.map(level)) : 0
  tasks.forEach(t => level(t.id))
  const layers = [], parents = {}, edges = []
  const put = (id, l, ps) => { (layers[l] ||= []).push(id); parents[id] = ps }
  const byDepth = [...tasks].sort((a, b) => depth[a.id] - depth[b.id])
  byDepth.forEach(t => put(t.id, depth[t.id], []))
  byDepth.forEach(t => t.deps.forEach(d => {
    const stops = [d]
    for (let l = depth[d] + 1; l < depth[t.id]; l++) { const v = `${d}>${t.id}>${l}`; put(v, l, [stops.at(-1)]); stops.push(v) }
    parents[t.id].push(stops.at(-1))
    edges.push({ from: d, to: t.id, stops: [...stops, t.id] })
  }))
  const y = {}
  layers.forEach(ids => {
    const want = Object.fromEntries(ids.map((id, i) => [id, parents[id].length ? parents[id].reduce((a, p) => a + y[p], 0) / parents[id].length : i]))
    ids.sort((a, b) => want[a] - want[b]).forEach((id, i) => { y[id] = i - (ids.length - 1) / 2 })
  })
  return { depth, y, edges, layers }
}

function Graph({ job, runs, ti, run, task, go }) {
  const g = useMemo(() => layout(job.tasks), [job.yaml]), shown = run || runs.at(-1)
  const W = Math.min(300, Math.max(150, ...job.tasks.map(t => t.id.length * 8.2 + 30))), H = 54, GX = 70, GY = 26
  const rows = Math.max(...g.layers.map(l => l.length)), w = g.layers.length * (W + GX) - GX + 12, h = rows * (H + GY) - GY + 12
  const X = l => 6 + l * (W + GX), Y = v => h / 2 + v * (H + GY)
  const cut = s => s.length > 33 ? s.slice(0, 32) + '…' : s
  const path = e => {
    let d = `M${X(g.depth[e.from]) + W},${Y(g.y[e.from])}`
    e.stops.slice(1).forEach((s, i) => {
      const l = g.depth[e.from] + 1 + i, x = X(l), y0 = Y(g.y[e.stops[i]]), y1 = Y(g.y[s])
      d += `C${x - GX / 2},${y0} ${x - GX / 2},${y1} ${x},${y1}`
      if (i < e.stops.length - 2) d += `H${x + W}`
    })
    return d
  }
  return html`<p class="muted" style="margin-bottom:14px">${shown ? `States from the run of ${fmt(shown.logical_date)}` : 'No runs yet'}</p>
  <div class="graph"><svg viewBox="0 0 ${w} ${h}" style="width:${w}px;max-width:100%;min-width:${w * .62}px" role="group" aria-label="Task graph">
    ${g.edges.map(e => html`<path d=${path(e)} class=${task && (e.from === task.id || e.to === task.id) ? 'on' : ''} />`)}
    ${job.tasks.map(t => {
      const s = ti[shown?.id]?.[t.id]?.state || 'pending', open = () => shown && go({ run: shown.id, task: t.id })
      return html`<g class="node ${s} ${task?.id === t.id ? 'on' : ''}" transform="translate(${X(g.depth[t.id])},${Y(g.y[t.id]) - H / 2})" role="button" tabindex="0" aria-label="${t.id}, ${STATES[s]}" data-tip=${t.run.trim().slice(0, 300)} onClick=${open} onKeyDown=${onEnter(open)}>
        <rect width=${W} height=${H} rx="9" /><text x="14" y="23">${cut(t.id)}</text><text class="sub" x="14" y="41">${STATES[s]}</text></g>`
    })}</svg></div>`
}

function Gantt({ job, runs, ti, run, go, now }) {
  const shown = run || runs.at(-1), rows = job.tasks.map(t => ti[shown?.id]?.[t.id]).filter(x => x?.started_at)
  if (!rows.length) return html`<${Empty} title="Nothing has started yet">Bars appear once tasks in this run start.<//>`
  const a = Math.min(...rows.map(x => x.started_at)), span = Math.max(1000, Math.max(...rows.map(x => x.ended_at || now)) - a)
  return html`<p class="muted" style="margin-bottom:14px">Run of ${fmt(shown.logical_date)}, latest attempt of each task</p><div class="gantt">
    ${rows.map(x => html`<button class="link" style="text-align:left" onClick=${() => go({ run: shown.id, task: x.task_id })}>${x.task_id}</button>
      <div class="lane" data-tip="${x.task_id}\n${STATES[x.state]}, ${dur(took(x, now))}\n${fmt(x.started_at)}"><i class=${x.state} style="left:${(x.started_at - a) / span * 100}%;width:${took(x, now) / span * 100}%"></i></div>`)}
    <span></span><div class="scale"><span>${fmt(a, { timeStyle: 'medium' })}</span><span>${fmt(a + span / 2, { timeStyle: 'medium' })}</span><span>${fmt(a + span, { timeStyle: 'medium' })}</span></div></div>`
}

// ---------- charts ----------
const niceMax = ms => { const s = ms / 1000; return 1000 * ([1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 1200, 1800, 3600, 7200, 14400, 28800, 86400].map(x => x * 4).find(x => x >= s) || Math.ceil(s / 86400) * 86400) }
const tick = ms => { const s = ms / 1000; return s >= 3600 ? `${+(s / 3600).toFixed(1)}h` : s >= 60 ? `${+(s / 60).toFixed(1)}m` : `${+s.toFixed(1)}s` }

/** Shared frame: y axis in time, one slot per run, tooltip and click per slot. */
function Chart({ runs, max, tipFor, go, children }) {
  const W = 960, H = 300, L = 48, R = 34, B = 26, T = 8, top = niceMax(max), step = (W - L - R) / runs.length
  const x = i => L + step * (i + .5), y = v => T + (H - B - T) * (1 - v / top), every = Math.ceil(runs.length / 7)
  return html`<div class="chart"><svg viewBox="0 0 ${W} ${H}">
    ${[0, 1, 2, 3, 4].map(i => html`<line class="grid" x1=${L} x2=${W - R} y1=${y(top * i / 4)} y2=${y(top * i / 4)} /><text x=${L - 8} y=${y(top * i / 4) + 4} text-anchor="end">${i ? tick(top * i / 4) : 0}</text>`)}
    ${children({ x, y, step })}
    ${runs.map((r, i) => html`<g data-tip="${fmt(r.logical_date)}\n${tipFor(r)}" style="cursor:pointer" onClick=${() => go(r)}><rect class="hit" x=${L + step * i} y=${T} width=${step} height=${H - B - T} /></g>`)}
    ${runs.map((r, i) => i % every === 0 && html`<text x=${x(i)} y=${H - 6} text-anchor="middle">${fmt(r.logical_date, { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' })}</text>`)}
  </svg></div>`
}
const AsTable = ({ head, rows }) => html`<details><summary>Show as table</summary><div class="scroll"><table><thead><tr>${head.map(h => html`<th>${h}</th>`)}</tr></thead><tbody>${rows.map(r => html`<tr>${r.map(c => html`<td>${c}</td>`)}</tr>`)}</tbody></table></div></details>`

function RunDuration({ runs, go, now }) {
  const rs = runs.filter(r => r.started_at)
  if (!rs.length) return html`<${Empty} title="No durations yet">They appear after the first run starts.<//>`
  return html`<h2 style="margin-bottom:12px">Duration of each run</h2><${Chart} runs=${rs} max=${Math.max(...rs.map(r => took(r, now)))} go=${r => go({ run: r.id, task: null, tab: null })} tipFor=${r => `${STATES[r.state]}, ${dur(took(r, now))}`}>${({ x, y, step }) => rs.map((r, i) => {
    const w = Math.min(24, Math.max(2, step - 4)), h = y(0) - y(took(r, now)), c = Math.min(4, h, w / 2)
    return html`<path class=${r.state} fill="var(--c)" d="M${x(i) - w / 2},${y(0)}v${-(h - c)}q0,${-c} ${c},${-c}h${w - 2 * c}q${c},0 ${c},${c}v${h - c}z" />`
  })}<//>
  <${AsTable} head=${['Run', 'State', 'Duration']} rows=${[...rs].reverse().map(r => [fmt(r.logical_date), STATES[r.state], dur(took(r, now))])} />`
}

function TaskDuration({ job, runs, ti, task, go, now }) {
  const of = (r, id) => took(ti[r.id]?.[id], now)
  const rs = runs.filter(r => job.tasks.some(t => of(r, t.id) != null))
  if (!rs.length) return html`<${Empty} title="No durations yet">They appear after the first run starts.<//>`
  // At most 8 lines: beyond that, the slowest tasks. Pick a task in the grid to see it alone.
  const avg = id => { const v = rs.map(r => of(r, id)).filter(v => v != null); return v.reduce((a, b) => a + b, 0) / (v.length || 1) }
  const keep = [...job.tasks].sort((a, b) => avg(b.id) - avg(a.id)).slice(0, 8)
  const series = task ? [task] : job.tasks.filter(t => keep.includes(t)), color = i => `var(--c${i + 1})`
  const runsWith = task ? rs.filter(r => of(r, task.id) != null) : rs
  if (!runsWith.length) return html`<${Empty} title="No durations yet">This task has not started in the runs shown.<//>`
  return html`<h2 style="margin-bottom:12px">${task ? `Duration of ${task.id}` : job.tasks.length > 8 ? 'Duration of the 8 slowest tasks' : 'Duration of each task'}</h2>
  ${series.length > 1 && html`<div class="keys">${series.map((t, i) => html`<span><i style="background:${color(i)}"></i>${t.id}</span>`)}</div>`}
  <${Chart} runs=${runsWith} max=${Math.max(...runsWith.flatMap(r => series.map(t => of(r, t.id) || 0)))} go=${r => go({ run: r.id })} tipFor=${r => series.map(t => `${t.id}: ${dur(of(r, t.id)) || 'did not run'}`).join('\n')}>${({ x, y }) => series.map((t, i) => {
    let d = '', pen = false
    runsWith.forEach((r, k) => { const v = of(r, t.id); if (v == null) pen = false; else { d += `${pen ? 'L' : 'M'}${x(k)},${y(v)}`; pen = true } })
    return html`<path d=${d} fill="none" stroke=${color(i)} stroke-width="2" stroke-linejoin="round" stroke-linecap="round" />
      ${runsWith.length <= 60 && runsWith.map((r, k) => of(r, t.id) != null && html`<circle cx=${x(k)} cy=${y(of(r, t.id))} r="4" fill=${color(i)} stroke="var(--panel)" stroke-width="2" />`)}`
  })}<//>
  <${AsTable} head=${['Run', ...series.map(t => t.id)]} rows=${[...runsWith].reverse().map(r => [fmt(r.logical_date), ...series.map(t => dur(of(r, t.id)))])} />`
}

function Calendar({ job, setBefore }) {
  const { data } = useApi(`/jobs/${enc(job.id)}/calendar`, 30000)
  if (!data) return html`<${Loading} />`
  const by = Object.fromEntries(data.map(d => [d.day, d])), today = new Date(dayOf(Date.now()) + 'T00:00Z').getTime(), DAY = 86400000
  const start = today - (364 + new Date(today).getUTCDay()) * DAY, weeks = Math.floor((today - start) / DAY / 7) + 1
  const iso = ms => new Date(ms).toISOString().slice(0, 10)
  return html`<h2 style="margin-bottom:12px">Runs per day, last 12 months</h2><div class="cal" ref=${el => { if (el) el.scrollLeft = 1e6 }}>${Array.from({ length: weeks }, (_, w) => {
    const first = new Date(start + w * 7 * DAY), month = first.getUTCDate() <= 7
    return html`<span>${month ? first.toLocaleString('en', { month: 'short', timeZone: 'UTC' }) : ''}</span>${Array.from({ length: 7 }, (_, d) => {
      const ms = start + (w * 7 + d) * DAY, day = iso(ms), x = by[day]
      if (ms > today) return html`<i style="visibility:hidden"></i>`
      return html`<i class=${x ? (x.failed ? 'failed' : x.success === x.total ? 'success' : 'running') : ''} data-tip="${day}\n${x ? `${plural(x.total, 'run')}, ${x.failed} failed` : 'No runs'}" style=${x ? 'cursor:pointer' : ''} onClick=${() => x && setBefore(day)}></i>`
    })}`
  })}</div><p class="muted" style="margin-top:12px">Red means at least one run failed that day. Click a day to show the runs up to it.</p>`
}

// ---------- task tabs ----------
function Logs({ run, task, inst, now }) {
  const [pick, setPick] = useState(null), [wrap, setWrap] = useState(localStorage.wrap !== 'off'), [log, setLog] = useState({ text: '' })
  const box = useRef(), stick = useRef(true), n = pick && pick <= inst.try ? pick : inst.try, live = inst.state === 'running' && n === inst.try
  const url = `/runs/${run.id}/log/${enc(task.id)}/${n}`
  useEffect(() => { setPick(null) }, [run.id, task.id])
  useEffect(() => {
    if (!n) return
    let timer, dead = false, at, text = ''
    setLog({ text: '' }); stick.current = true
    const load = async () => {
      try {
        const r = await api(url + (at == null ? '' : `?offset=${at}`))
        if (dead) return
        at = r.missing ? undefined : r.offset
        if (r.text || r.missing || r.cut) { text += r.text; setLog(l => ({ text, missing: r.missing, cut: l.cut || r.cut })) }
      } catch (e) { if (!dead) toast(e.message, true) }
      if (!dead && live) timer = setTimeout(load, 1000)
    }
    load()
    return () => { dead = true; clearTimeout(timer) }
  }, [url, live])
  useEffect(() => { if (stick.current && box.current) box.current.scrollTop = 1e9 }, [log])
  if (!n) return html`<${Empty} title="No log yet">${inst.state === 'skipped' || inst.state === 'upstream_failed' ? 'This task did not run.' : 'The log appears when the task starts.'}<//>`
  return html`<div class="row">
    <div class="seg" role="group" aria-label="Attempt">${Array.from({ length: inst.try }, (_, i) => i + 1).slice(-12).map(i => html`<button aria-pressed=${i === n} onClick=${() => setPick(i)}>${i === 1 && inst.try === 1 ? 'Attempt 1' : i}</button>`)}</div>
    <${State} s=${n === inst.try ? inst.state : 'failed'} hidden=${n !== inst.try} />
    <label class="check push"><input type="checkbox" checked=${wrap} onChange=${e => { setWrap(e.target.checked); localStorage.wrap = e.target.checked ? 'on' : 'off' }} />Wrap lines</label>
    <a class="link" href="/api${url}?download=true">Download</a></div>
  ${log.cut && html`<p class="muted" style="margin-top:8px">Showing the end of a long log. Download it to see everything.</p>`}
  <pre class="log ${wrap ? 'wrap' : ''}" ref=${box} tabindex="0" aria-label="Task log" onScroll=${e => { const b = e.target; stick.current = b.scrollHeight - b.scrollTop - b.clientHeight < 40 }}>${log.missing ? 'The log file for this attempt no longer exists.' : log.text.split('\n').map(l => {
    const m = l.match(/^(\[[\d :-]+\]) (.*)$/s), t = m ? m[2] : l
    return html`${m && html`<span class="t">${m[1]} </span>`}<span class=${/\b(error|exception|traceback|fatal)\b/i.test(t) ? 'e' : /\bwarn(ing)?\b/i.test(t) ? 'w' : ''}>${t}</span>${'\n'}`
  })}</pre>`
}

const TaskXcom = ({ run, task }) => html`<${XcomTable} query="run=${run.id}&task=${enc(task.id)}" bare />`
const JobEvents = ({ job, run, task }) => html`<${EventTable} query="job=${enc(job.id)}${run ? `&run=${run.id}` : ''}${run && task ? `&task=${enc(task.id)}` : ''}" bare />`

function XcomTable({ query, bare, filter = '' }) {
  const [page, setPage] = usePage(query, filter)
  const { data, error, reload } = useApi(`/xcoms?${query}&q=${enc(filter)}&page=${page}`)
  if (!data) return html`<${Loading} error=${error} />`
  const { rows, total } = data
  if (!total) return html`<${Empty} title=${filter ? 'No XComs match' : 'No XComs yet'}>${filter ? 'Change the search text.' : html`Share a value from a task with <code>cronflow xcom push key value</code>.`}<//>`
  const pretty = v => { try { return JSON.stringify(JSON.parse(v), null, 2) } catch { return v } }
  return html`<div class="scroll"><table><thead><tr><th>Key</th><th>Value</th>${!bare && html`<th>Job</th><th>Task</th><th>Run</th>`}<th>Saved</th><th></th></tr></thead><tbody>${rows.map(x => html`<tr key="${x.run_id}/${x.task_id}/${x.key}">
    <td><b>${x.key}</b></td><td><button class="link mono clip" style="text-align:left;display:block" onClick=${() => openDialog({ title: x.key, body: html`<pre class="code" style="max-height:60vh;overflow:auto">${pretty(x.value)}</pre>` })}>${x.value.slice(0, 200) || '(empty)'}</button></td>
    ${!bare && html`<td><a class="link" href=${link(x.job_id)}>${x.job_id}</a></td><td>${x.task_id}</td><td class="when"><a class="link" href=${link(x.job_id, { run: x.run_id, task: x.task_id, tab: 'xcom' })}>${fmt(x.logical_date)}</a></td>`}
    <td class="when">${fmt(x.created_at)}</td>
    <td><button class="btn icon danger" aria-label="Delete ${x.key}" data-tip="Delete" onClick=${() => openDialog({ title: `Delete XCom ${x.key}?`, action: 'Delete', danger: true, body: html`<p>From ${x.job_id}, task ${x.task_id}.</p>`, submit: () => act(() => api(`/xcoms/${x.run_id}/${enc(x.task_id)}/${enc(x.key)}`, 'DELETE'), 'XCom deleted').then(ok => { reload(); return ok }) })}><${Icon} d=${TRASH} /></button></td></tr>`)}</tbody></table></div><${Pager} page=${page} total=${total} set=${setPage} />`
}

function EventTable({ query = '', bare }) {
  const [page, setPage] = usePage(query)
  const { data, error } = useApi(`/events?${query}&page=${page}`)
  if (!data) return html`<${Loading} error=${error} />`
  if (!data.total) return html`<${Empty} title="Nothing here yet">Triggers, clears, failures and notifications are listed here.<//>`
  return html`<div class="scroll"><table><thead><tr><th>Time</th><th>Event</th>${!bare && html`<th>Job</th>`}<th>Task</th><th>Details</th></tr></thead><tbody>${data.rows.map(e => html`<tr key=${e.id}>
    <td class="when">${fmt(e.at)}</td><td style="white-space:nowrap">${STATES[e.event] || e.event}</td>${!bare && html`<td><a class="link" href=${link(e.job_id, { run: e.run_id })}>${e.job_id}</a></td>`}
    <td>${e.task_id && e.run_id ? html`<a class="link" href=${link(e.job_id, { run: e.run_id, task: e.task_id, tab: 'logs' })}>${e.task_id}</a>` : e.task_id}</td><td style="overflow-wrap:anywhere">${e.detail}</td></tr>`)}</tbody></table></div><${Pager} page=${page} total=${data.total} set=${setPage} />`
}

// ---------- other pages ----------
const Page = ({ title, note, side, children }) => html`<main><div class="row" style="margin-bottom:16px"><div><h1>${title}</h1>${note && html`<p class="muted">${note}</p>`}</div><span class="push row">${side}</span></div>${children}</main>`

function Variables() {
  const { data, error, reload } = useApi('/variables'), [text, setText] = useState(''), [page, setPage] = usePage(text)
  const edit = v => openDialog({
    title: v ? `Edit ${v.key}` : 'Add variable', action: 'Save',
    body: html`${!v && html`<label class="f">Key<input class="input mono" name="key" required pattern="[A-Za-z0-9_.\\-]+" title="Letters, digits, _ - and ." autofocus /></label>`}
      <label class="f">Value<textarea class="input mono" name="value" placeholder=${v?.encrypted ? 'Leave empty to keep the current value' : ''}>${v?.value || ''}</textarea></label>
      <label class="f">Description (optional)<input class="input" name="description" value=${v?.description || ''} /></label>
      <label class="check"><input type="checkbox" name="encrypted" checked=${!!v?.encrypted} />Encrypt. The value is hidden here and masked in logs</label>`,
    submit: f => act(() => api(`/variables/${enc(v?.key || f.key)}`, 'PUT', { value: v?.encrypted && !f.value ? null : f.value, description: f.description, encrypted: !!f.encrypted, create: !v }), 'Variable saved').then(ok => { reload(); return ok }),
  })
  const remove = v => openDialog({ title: `Delete ${v.key}?`, action: 'Delete', danger: true, body: html`<p>Tasks that use it will fail.</p>`, submit: () => act(() => api(`/variables/${enc(v.key)}`, 'DELETE'), 'Variable deleted').then(ok => { reload(); return ok }) })
  const rows = data?.filter(v => (v.key + v.description).toLowerCase().includes(text.toLowerCase()))
  return html`<${Page} title="Variables" note=${html`Use one in a job with <code>${'{{ var.key }}'}</code> under env, or <code>cronflow var get key</code>.`}
    side=${html`<input class="input" type="search" placeholder="Search variables" aria-label="Search variables" value=${text} onInput=${e => setText(e.target.value)} /><button class="btn primary" onClick=${() => edit()}>Add variable</button>`}>
    <div class="panel scroll">${!data ? html`<${Loading} error=${error} />` : !rows.length ? html`<${Empty} title=${data.length ? 'No variables match' : 'No variables yet'}>${data.length ? 'Change the search text.' : 'Add one to share a setting or a secret between jobs.'}<//>` : html`<table>
      <thead><tr><th>Key</th><th>Value</th><th>Description</th><th>Updated</th><th></th></tr></thead><tbody>${slice(rows, page).map(v => html`<tr key=${v.key}>
        <td><b>${v.key}</b></td><td>${v.encrypted ? html`<span class="chip">Encrypted</span>` : html`<div class="mono clip">${v.value}</div>`}</td><td>${v.description}</td><td class="when">${fmt(v.updated_at)}</td>
        <td style="white-space:nowrap;text-align:right"><button class="btn" aria-label="Edit ${v.key}" onClick=${() => edit(v)}>Edit</button> <button class="btn danger" aria-label="Delete ${v.key}" onClick=${() => remove(v)}>Delete</button></td></tr>`)}</tbody></table>`}</div><${Pager} page=${page} total=${rows?.length || 0} set=${setPage} /><//>`
}

function Xcoms() {
  const [text, setText] = useState('')
  return html`<${Page} title="XComs" note="Values that tasks share with each other." side=${html`<input class="input" type="search" placeholder="Search job, task or key" aria-label="Search XComs" value=${text} onInput=${e => setText(e.target.value)} />`}><div class="panel"><${XcomTable} query="" filter=${text} /></div><//>`
}

function Config() {
  const { data: d, error } = useApi('/config')
  if (!d) return html`<${Loading} error=${error} />`
  const show = o => Object.entries(o).map(([k, v]) => [k, html`<code>${v == null || v === '' ? 'not set' : String(v)}</code>`])
  const names = { server: 'Server', scheduler: 'Scheduler', defaults: 'Task defaults', on: 'Notifications', storage: 'Storage', env: 'Central environment' }
  return html`<${Page} title="Config" note=${html`Edit <code>${d.file}</code> to change this. Host and port need a restart, the rest is picked up automatically.`}>
    <div class="panel body">${Object.entries(names).map(([k, n]) => html`<section><h2>${n}</h2>${Object.keys(d[k]).length ? html`<${KV} items=${show(d[k])} />` : html`<p class="muted">Nothing set</p>`}</section>`)}</div><//>`
}

function Clock() {
  const [, set] = useState(0)
  useEffect(() => { const t = setInterval(() => set(n => n + 1), 1000); return () => clearInterval(t) }, [])
  return html`<span class="clock">${fmt(Date.now(), { timeStyle: 'medium' })} ${tz}</span>`
}

function App() {
  const { path, q } = useHash(), page = path[0] || 'home'
  const [theme, setTheme] = useState(document.documentElement.dataset.theme)
  useEffect(() => { document.title = page === 'job' ? `${path[1]} - cronflow` : 'cronflow' }, [page, path[1]])
  const flip = () => { const t = theme === 'dark' ? 'light' : 'dark'; document.documentElement.dataset.theme = localStorage.theme = t; setTheme(t) }
  const nav = [['home', 'Jobs', '#/'], ['variables', 'Variables', '#/variables'], ['xcoms', 'XComs', '#/xcoms'], ['events', 'Event log', '#/events'], ['config', 'Config', '#/config']]
  return html`<header class="bar"><a class="logo" href="#/"><svg width="24" height="24" viewBox="0 0 24 24" aria-hidden="true"><path d="M3 6h5c5 0 3 12 8 12h5M3 18h5c5 0 3-12 8-12h5" fill="none" stroke="#9be0ee" stroke-width="2.6" stroke-linecap="round" /></svg>cronflow</a>
    <nav aria-label="Main">${nav.map(([k, n, h]) => html`<a href=${h} aria-current=${page === k || (k === 'home' && page === 'job') ? 'page' : null}>${n}</a>`)}</nav>
    <div class="end"><${Clock} /><button onClick=${flip}>${theme === 'dark' ? 'Light' : 'Dark'} theme</button></div></header>
  ${page === 'job' ? html`<${JobPage} key=${path[1]} id=${path[1]} q=${q} />` : page === 'variables' ? html`<${Variables} />` : page === 'xcoms' ? html`<${Xcoms} />` : page === 'config' ? html`<${Config} />`
    : page === 'events' ? html`<${Page} title="Event log" note="Newest first."><div class="panel"><${EventTable} /></div><//>` : html`<${Home} />`}
  <${Dialog} /><${Toast} />`
}
await api('/config').then(c => { tz = c.scheduler.timezone }).catch(() => {})
render(html`<${App} />`, document.getElementById('app'))
