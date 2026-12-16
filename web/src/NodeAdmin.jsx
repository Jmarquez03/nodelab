import { useEffect, useState } from 'react'

const pct = (sorted, p) => sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))]

// Traffic into a node over the last 10 s, from the proxy events the page already receives.
export function Traffic({ samples, tcp }) {
  if (tcp) {
    const opened = samples.filter((s) => s.path === 'connect')
    const refused = opened.filter((s) => s.status !== 200).length
    return (
      <dl className="stats">
        <dt>Connections</dt><dd>{opened.length} in 10 s</dd>
        <dt>Refused or failed</dt><dd>{refused}</dd>
      </dl>
    )
  }
  if (!samples.length) return <p className="hint">No requests in the last 10 s.</p>
  const ms = samples.map((s) => s.ms).sort((a, b) => a - b)
  const failed = samples.filter((s) => !(s.status >= 200 && s.status < 400)).length
  return (
    <dl className="stats">
      <dt>Requests</dt><dd>{(samples.length / 10).toFixed(1)}/s</dd>
      <dt>Errors</dt><dd className={failed ? 'bad' : ''}>{Math.round((failed / samples.length) * 100)}%</dd>
      <dt>Latency p50 / p99</dt><dd>{pct(ms, 50)} / {pct(ms, 99)} ms</dd>
    </dl>
  )
}

// CPU and memory of a running container, from docker stats (which takes about a second per read).
export function Resources({ node }) {
  const [stats, setStats] = useState(null)
  const live = node.runtime === 'docker' && node.state === 'running' && !node.host
  useEffect(() => {
    setStats(null)
    if (!live) return
    let gone = false
    let timer
    const poll = () =>
      fetch(`/api/nodes/${node.id}/stats`)
        .then((r) => (r.ok ? r.json() : null))
        .catch(() => null)
        .then((s) => {
          if (gone) return
          setStats(s)
          timer = setTimeout(poll, 2000)
        })
    poll()
    return () => {
      gone = true
      clearTimeout(timer)
    }
  }, [node.id, live])
  if (node.host) return <p className="hint">Shown only for nodes on this machine for now; {node.id} runs on {node.host}.</p>
  if (node.runtime !== 'docker') return <p className="hint">CPU and memory are shown for Docker nodes.</p>
  if (!live) return <p className="hint">Shown while the node runs.</p>
  if (!stats) return <p className="hint">Reading…</p>
  return (
    <dl className="stats">
      <dt>CPU</dt><dd>{stats.cpu} <span className="hint">(100% = one core)</span></dd>
      <dt>Memory</dt><dd>{stats.memory}</dd>
    </dl>
  )
}

const envText = (env) => Object.entries(env || {}).map(([k, v]) => `${k}=${v}`).join('\n')

// Edits command, image, env and limits. Mount with key={node.id} so a new node starts a fresh form.
export function Settings({ node, run, api }) {
  const docker = node.runtime === 'docker'
  const custom = !node.role
  const initial = {
    command: (node.command || []).join(' '),
    image: node.image || '',
    env: envText(node.env),
    cpus: String(node.cpus || ''), // strings, like the inputs, so a saved form compares clean
    memoryMb: String(node.memoryMb || ''),
  }
  const [form, setForm] = useState(initial)
  const [error, setError] = useState('')
  const dirty = JSON.stringify(form) !== JSON.stringify(initial)
  const field = (name) => ({ value: form[name], onChange: (ev) => setForm({ ...form, [name]: ev.target.value }) })

  const save = (ev) => {
    ev.preventDefault()
    const env = {}
    for (const line of form.env.split('\n')) {
      if (!line.trim()) continue
      const i = line.indexOf('=')
      if (i < 1) return setError(`"${line}" needs the form KEY=value`)
      env[line.slice(0, i).trim()] = line.slice(i + 1)
    }
    setError('')
    run(api('PUT', `/nodes/${node.id}`, {
      // shortcut: arguments split on spaces, so one can't contain a space; take a list if that bites
      command: form.command.trim() ? form.command.trim().split(/\s+/) : undefined,
      image: form.image.trim() || undefined,
      env,
      cpus: +form.cpus || 0,
      memoryMb: +form.memoryMb || 0,
    }))
  }

  return (
    <form className="settings" onSubmit={save}>
      {custom && docker && <label>Image<input {...field('image')} spellCheck="false" /></label>}
      {custom && <label>{docker ? 'Arguments' : 'Command'}<input {...field('command')} spellCheck="false" /></label>}
      <label>Environment <span className="hint">one KEY=value per line</span>
        <textarea {...field('env')} rows={Math.max(2, form.env.split('\n').length)} spellCheck="false" />
      </label>
      {docker && (
        <div className="row">
          <label>CPU limit<input type="number" min="0" step="0.25" placeholder="none" {...field('cpus')} /></label>
          <label>Memory (MB)<input type="number" min="0" step="64" placeholder="none" {...field('memoryMb')} /></label>
        </div>
      )}
      {error && <p className="error" role="alert">{error}</p>}
      <div className="row">
        <button type="submit" disabled={!dirty}>{node.state === 'running' ? 'Save and restart' : 'Save'}</button>
        {dirty && <button type="button" className="link" onClick={() => { setForm(initial); setError('') }}>Discard</button>}
      </div>
    </form>
  )
}

// Runs one command at a time inside the container. Mount with key={node.id}.
export function Terminal({ node }) {
  const [cmd, setCmd] = useState('')
  const [busy, setBusy] = useState(false)
  const [history, setHistory] = useState([]) // newest last
  if (node.host) return <p className="hint">{node.id} runs on {node.host}. The terminal works only for nodes on this machine for now.</p>
  if (node.runtime !== 'docker') return <p className="hint">{node.id} runs as a process on this machine; use your own terminal.</p>
  const live = node.state === 'running'

  const exec = (ev) => {
    ev.preventDefault()
    if (!cmd.trim() || busy) return
    setBusy(true)
    fetch(`/api/nodes/${node.id}/exec`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ command: cmd }) })
      .then((r) => (r.ok ? r.json() : r.text().then((t) => ({ output: '', error: t }))))
      .catch((e) => ({ output: '', error: e.message }))
      .then((res) => {
        setHistory((h) => [...h.slice(-19), { cmd, ...res }])
        setCmd('')
        setBusy(false)
      })
  }

  return (
    <>
      {history.length > 0 && (
        <pre className="nodelog term" tabIndex={0} aria-label={`${node.id} terminal output`} aria-live="polite">
          {history.map((h, i) => (
            <span key={i}>
              <b>$ {h.cmd}</b>{'\n'}{h.output}
              {h.error && <span className="bad">{h.error}{'\n'}</span>}
            </span>
          ))}
        </pre>
      )}
      <form className="row term-input" onSubmit={exec}>
        <input value={cmd} onChange={(ev) => setCmd(ev.target.value)} disabled={!live} spellCheck="false"
          aria-label={`Command to run in ${node.id}`} placeholder={live ? 'ls /' : 'Start the node to run commands'} />
        <button type="submit" disabled={!live || busy || !cmd.trim()}>{busy ? 'Running…' : 'Run'}</button>
      </form>
    </>
  )
}

const PATTERNS = {
  constant: 'Constant: every user, all the time',
  ramp: 'Ramp: 0 to all users over one period, then hold',
  spike: 'Spike: a fifth of the users, all of them for the last 10 s of each period',
  wave: 'Wave: 0 to all users and back, once per period',
}

// The load generator's knobs, kept in its env (USERS, PATTERN, PERIOD_S, THINK_MS, PATHS). Mount with key={node.id}.
export function LoadSettings({ node, run, api }) {
  const env = node.env || {}
  const initial = {
    USERS: env.USERS || '10',
    PATTERN: env.PATTERN || 'constant',
    PERIOD_S: env.PERIOD_S || '60',
    THINK_MS: env.THINK_MS || '1000',
    PATHS: env.PATHS || '/work',
  }
  const [form, setForm] = useState(initial)
  const dirty = JSON.stringify(form) !== JSON.stringify(initial)
  const field = (name) => ({ value: form[name], onChange: (ev) => setForm({ ...form, [name]: ev.target.value }) })
  const save = (ev) => {
    ev.preventDefault()
    run(api('PUT', `/nodes/${node.id}`, { ...node, env: { ...env, ...form } }))
  }
  return (
    <form className="settings" onSubmit={save}>
      <div className="row">
        <label>Virtual users<input type="number" min="1" max="1000" {...field('USERS')} /></label>
        <label>Think time (ms)<input type="number" min="0" max="60000" step="100" {...field('THINK_MS')} /></label>
      </div>
      <label>Pattern
        <select {...field('PATTERN')}>
          {Object.entries(PATTERNS).map(([k, text]) => <option key={k} value={k}>{text}</option>)}
        </select>
      </label>
      {form.PATTERN !== 'constant' && <label>Period (s)<input type="number" min="5" max="3600" {...field('PERIOD_S')} /></label>}
      <label>Request mix <span className="hint">/path=weight, comma separated</span>
        <input {...field('PATHS')} spellCheck="false" />
      </label>
      <div className="row">
        <button type="submit" disabled={!dirty}>{node.state === 'running' ? 'Apply and restart' : 'Apply'}</button>
        {dirty && <button type="button" className="link" onClick={() => setForm(initial)}>Discard</button>}
      </div>
    </form>
  )
}

// Grows or shrinks the group a node belongs to, e.g. web1, web2, web3. Mount with key={node.id}.
export function Scale({ prefix, size, run, api }) {
  const [count, setCount] = useState(String(size))
  useEffect(() => setCount(String(size)), [size])
  const scale = (ev) => {
    ev.preventDefault()
    run(api('POST', `/groups/${encodeURIComponent(prefix)}/scale`, { count: +count }))
  }
  return (
    <form className="row scale" onSubmit={scale}>
      <label className="inline">Members of {prefix}*
        <input type="number" min="1" max="50" value={count} onChange={(ev) => setCount(ev.target.value)} />
      </label>
      <button type="submit" disabled={+count === size || !(+count >= 1)}>Scale</button>
    </form>
  )
}
