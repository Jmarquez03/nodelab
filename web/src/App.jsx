import Logo from './Logo.jsx'
import { useEffect, useRef, useState } from 'react'
import { LoadSettings, Resources, Scale, Settings, Terminal, Traffic } from './NodeAdmin.jsx'
import { LabFiles } from './LabFiles.jsx'
import { HostPicker, Machines } from './Machines.jsx'
import { Setup } from './Setup.jsx'

const R = 28 // node radius
const DOT_MS = 700 // how long a message dot takes to cross an edge
const DOT_LIMIT = 20 // above this many msgs/s an edge shows thickness + rate instead of dots
const DRAG_SLOP = 4 // px of movement before a press becomes a drag
const ROLES = ['client', 'load', 'lb', 'web']
const DATABASES = ['postgres', 'redis'] // always Docker containers, with a data volume
const ROLE_INFO = { client: 'steady requests', load: 'virtual users', lb: 'load balancer', web: 'web server' }
const kb = (n) => (n < 1024 ? `${n} B` : `${(n / 1024).toFixed(1)} kB`)
// one line in an edge's message log; TCP edges report connections, not requests
const describe = (m) => {
  if (m.method !== 'TCP') return `${m.method} ${m.path} → ${m.status || 'dropped'} · ${m.ms}ms`
  if (m.path === 'connect') return `TCP connect → ${m.status === 200 ? 'open' : m.status ? 'node down' : 'refused'}`
  return `TCP close · ${kb(m.bytes || 0)} · ${m.ms}ms${m.status ? '' : ' · cut by partition'}`
}
const reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches
const isOk = (status) => status >= 200 && status < 400
const kind = (n) => n.role || n.image?.replace(/:latest$/, '') || 'custom'

const api = (method, path, body) =>
  fetch('/api' + path, {
    method,
    headers: body ? { 'Content-Type': 'application/json' } : {},
    body: body && JSON.stringify(body),
  }).then(async (r) => {
    if (!r.ok) throw new Error(await r.text())
  })

export default function App() {
  const [lab, setLab] = useState({ running: false, defaultRuntime: 'process', nodes: [], edges: [] })
  const [live, setLive] = useState(true)
  const [sel, setSel] = useState(null) // { kind: 'node' | 'edge', id }
  const [connect, setConnect] = useState(undefined) // undefined: off, null: pick source, id: pick target
  const [err, setErr] = useState('')
  const [, setFrame] = useState(0)
  const dots = useRef([]) // { edge, t0, ok }
  const hits = useRef({}) // edge id -> [{ t, ok }] from the last second
  const logs = useRef({}) // edge id -> latest messages, newest first
  const samples = useRef({}) // edge id -> messages from the last 10 s, for node traffic stats
  const drag = useRef(null)
  const addBtn = useRef(null)
  const svg = useRef(null)
  const [nodeLog, setNodeLog] = useState('')
  const [confirmDel, setConfirmDel] = useState(null) // node id waiting for the keep-or-delete-data choice
  const [setupOpen, setSetupOpen] = useState(false)
  const undo = useRef([]) // deletions, newest last: { node, edges }
  const keys = useRef({}) // this render's sel, remove and restore, for the window key handler
  const [toast, setToast] = useState('')
  useEffect(() => {
    if (!toast) return
    const t = setTimeout(() => setToast(''), 6000)
    return () => clearTimeout(t)
  }, [toast])
  useEffect(() => {
    const onKey = (ev) => {
      // Leave typing alone: Delete and Ctrl+Z keep their text meaning in fields, and dialogs own their keys.
      if (ev.target.closest?.('input, textarea, select, [contenteditable]') || document.querySelector('dialog[open]')) return
      const { sel, remove, restore } = keys.current
      if ((ev.key === 'Delete' || ev.key === 'Backspace') && sel && !ev.repeat) {
        ev.preventDefault()
        remove(sel.kind, sel.id)
      } else if ((ev.ctrlKey || ev.metaKey) && !ev.shiftKey && !ev.altKey && ev.key.toLowerCase() === 'z') {
        ev.preventDefault()
        restore()
      }
    }
    addEventListener('keydown', onKey)
    return () => removeEventListener('keydown', onKey)
  }, [])
  const [templates, setTemplates] = useState([])
  useEffect(() => {
    fetch('/api/setup/settings').then((r) => r.json()).then((s) => !s.done && setSetupOpen(true), () => {})
    fetch('/api/templates').then((r) => r.json()).then(setTemplates, () => {})
  }, [])
  const logBox = useRef(null)
  const stickToEnd = useRef(true) // follow new output unless the user scrolled up to read
  const selId = sel?.kind === 'node' ? sel.id : null

  useEffect(() => {
    setNodeLog('')
    setConfirmDel(null)
    stickToEnd.current = true
    if (!selId) return
    let gone = false
    const poll = () =>
      fetch(`/api/nodes/${selId}/logs`)
        .then((r) => (r.ok ? r.text() : ''))
        .then((t) => !gone && setNodeLog(t), () => {})
    poll()
    const timer = setInterval(poll, 1000)
    return () => {
      gone = true
      clearInterval(timer)
    }
  }, [selId])

  useEffect(() => {
    const box = logBox.current
    if (box && stickToEnd.current) box.scrollTop = box.scrollHeight
  }, [nodeLog])

  useEffect(() => {
    const es = new EventSource('/api/events')
    es.onopen = () => setLive(true)
    es.onerror = () => setLive(false) // EventSource retries on its own
    es.onmessage = (ev) => {
      const e = JSON.parse(ev.data)
      if (e.type === 'state') return setLab(e.state)
      const now = performance.now()
      const ok = isOk(e.status)
      const h = (hits.current[e.edge] = (hits.current[e.edge] || []).filter((x) => now - x.t < 1000))
      h.push({ t: now, ok })
      if (!reduceMotion && h.length <= DOT_LIMIT) dots.current.push({ edge: e.edge, t0: now, ok })
      const log = (logs.current[e.edge] = logs.current[e.edge] || [])
      log.unshift(e)
      log.length = Math.min(log.length, 30)
      const s = (samples.current[e.edge] = (samples.current[e.edge] || []).filter((x) => now - x.t < 10000))
      s.push({ t: now, status: e.status, ms: e.ms, path: e.path })
    }
    let raf
    const loop = () => {
      const now = performance.now()
      dots.current = dots.current.filter((d) => now - d.t0 < DOT_MS)
      setFrame((f) => f + 1)
      raf = requestAnimationFrame(loop)
    }
    loop()
    return () => {
      es.close()
      cancelAnimationFrame(raf)
    }
  }, [])

  const run = (p) => p.then(() => setErr(''), (e) => setErr(e.message))
  const byId = Object.fromEntries(lab.nodes.map((n) => [n.id, n]))
  const now = performance.now()
  const recent = (id) => (hits.current[id] || []).filter((x) => now - x.t < 1000)

  const point = (ev) => {
    const r = svg.current.getBoundingClientRect()
    return { x: ev.clientX - r.left, y: ev.clientY - r.top }
  }
  const clamp = (v) => Math.max(R + 8, v)
  // Pass plain values, never read drag.current here: React may run this updater after pointerup has cleared the ref.
  const moveLocal = (id, x, y) => setLab((s) => ({ ...s, nodes: s.nodes.map((n) => (n.id === id ? { ...n, x, y } : n)) }))
  const moveNode = (id, x, y) => {
    moveLocal(id, clamp(x), clamp(y))
    run(api('POST', `/nodes/${id}/move`, { x: clamp(x), y: clamp(y) }))
  }

  const clickNode = (id) => {
    if (connect === undefined) return setSel({ kind: 'node', id })
    if (connect === null) return setConnect(id)
    if (connect !== id) run(api('POST', '/edges', { from: connect, to: id }))
    setConnect(undefined)
  }

  const addNode = (role) => {
    let i = 1
    while (byId[role + i]) i++
    const runtime = DATABASES.includes(role) ? undefined : lab.defaultRuntime // the server runs databases in Docker
    run(api('POST', '/nodes', { id: role + i, role, runtime, x: 80 + Math.random() * 500, y: 80 + Math.random() * 350 }))
  }

  const activate = (fn) => (ev) => {
    if (ev.key === 'Enter' || ev.key === ' ') {
      ev.preventDefault()
      fn()
    }
  }

  // Deleting keeps what it takes on undo.current, so Ctrl+Z (or the toast's Undo) can put it back.
  // A node's data volume is kept, so undoing restores its data too; deleting the data is never undoable.
  const remove = (kind, id) => {
    const node = kind === 'node' && byId[id]
    const edges = node ? lab.edges.filter((e) => e.from === id || e.to === id) : lab.edges.filter((e) => e.id === id)
    if (!node && !edges.length) return
    setSel(null)
    run(api('DELETE', `/${kind}s/${id}`).then(() => {
      undo.current.push({ node, edges })
      setToast(`Deleted ${node ? id : `${edges[0].from} → ${edges[0].to}`}`)
    }))
  }
  const restore = () => {
    const u = undo.current.pop()
    if (!u) return
    const { state, port, ...node } = u.node || {}
    run((async () => {
      if (u.node) await api('POST', '/nodes', node)
      for (const e of u.edges) {
        await api('POST', '/edges', { from: e.from, to: e.to })
        const { latencyMs, jitterMs, dropPct, partitioned, bandwidthKBps } = e
        if (latencyMs || jitterMs || dropPct || partitioned || bandwidthKBps) {
          await api('PUT', `/edges/${e.id}/faults`, { latencyMs, jitterMs, dropPct, partitioned, bandwidthKBps })
        }
      }
      setSel(u.node ? { kind: 'node', id: node.id } : { kind: 'edge', id: u.edges[0].id })
      setToast(`Restored ${u.node ? node.id : `${u.edges[0].from} → ${u.edges[0].to}`}`)
    })())
  }
  const deleteNode = (id, withData) => {
    if (!withData) return remove('node', id)
    setSel(null)
    run(api('DELETE', `/nodes/${id}?volume=delete`))
  }
  keys.current = { sel, remove, restore }

  const selNode = sel?.kind === 'node' && byId[sel.id]
  const hostOf = (n) => n.host && (lab.hosts || []).find((h) => h.name === n.host)
  const up = selNode && ['running', 'paused'].includes(selNode.state)
  const remote = selNode && hostOf(selNode) && !hostOf(selNode).local // pause and graceful stop work on this machine only
  const selEdge = sel?.kind === 'edge' && lab.edges.find((e) => e.id === sel.id)
  const inbound = selNode ? lab.edges.filter((e) => e.to === selNode.id) : []
  const inSamples = inbound.flatMap((e) => (samples.current[e.id] || []).filter((x) => now - x.t < 10000))
  const outbound = selNode ? lab.edges.filter((e) => e.from === selNode.id) : []
  const outSamples = outbound.flatMap((e) => (samples.current[e.id] || []).filter((x) => now - x.t < 10000))
  const group = selNode ? selNode.id.match(/^(.*\D)(\d+)$/)?.[1] : undefined // web3 -> web
  const groupSize = group ? lab.nodes.filter((n) => n.id.startsWith(group) && /^\d+$/.test(n.id.slice(group.length))).length : 0
  const setFaults = (e, patch) => run(api('PUT', `/edges/${e.id}/faults`, {
    latencyMs: e.latencyMs, jitterMs: e.jitterMs, dropPct: e.dropPct, partitioned: e.partitioned, bandwidthKBps: e.bandwidthKBps, ...patch,
  }))
  const width = Math.max(0, ...lab.nodes.map((n) => n.x)) + R + 40
  const height = Math.max(0, ...lab.nodes.map((n) => n.y)) + R + 40

  return (
    <div className="app">
      <header>
        <strong className="brand"><Logo />nodelab</strong>
        <button className={lab.running ? 'stop' : 'start'} onClick={() => run(api('POST', lab.running ? '/stop' : '/start'))}>
          {lab.running ? 'Stop' : 'Start'}
        </button>
        <button ref={addBtn} popoverTarget="add-menu" aria-haspopup="true">Add node</button>
        <div id="add-menu" popover="auto" className="menu" aria-label="Add node" onBeforeToggle={(ev) => {
          if (ev.newState !== 'open') return
          const r = addBtn.current.getBoundingClientRect() // open from the button, not the middle of the screen
          Object.assign(ev.currentTarget.style, { top: r.bottom + 6 + 'px', left: Math.min(r.left, innerWidth - 232) + 'px' })
        }}>
          <p className="menu-label">Workloads, as {lab.defaultRuntime === 'docker' ? 'containers' : 'processes'}</p>
          {ROLES.map((r) => <button key={r} onClick={(ev) => { ev.currentTarget.parentElement.hidePopover(); addNode(r) }}>{r}<span>{ROLE_INFO[r]}</span></button>)}
          <p className="menu-label">Databases, in Docker</p>
          {DATABASES.map((r) => <button key={r} onClick={(ev) => { ev.currentTarget.parentElement.hidePopover(); addNode(r) }}>{r}<span>with a data volume</span></button>)}
        </div>
        <button aria-pressed={connect !== undefined} onClick={() => setConnect(connect === undefined ? null : undefined)}>
          {connect === undefined ? 'Connect' : connect === null ? 'Pick the caller…' : `${connect} → pick the target…`}
        </button>
        <button className="push-right" onClick={() => setSetupOpen(true)}>Setup</button>
      </header>
      {setupOpen && <Setup templates={templates} api={api} onClose={() => setSetupOpen(false)} />}
      {!live && (
        <p className="banner" role="status">Can't reach the nodelab server. Retrying… Check that <code>nodelab server</code> is still running.</p>
      )}
      {err && (
        <p className="banner err" role="alert">
          {err}
          <button onClick={() => setErr('')}>Dismiss</button>
        </p>
      )}
      <main>
        <div className="canvas">
          {lab.nodes.length === 0 && <p className="empty">No nodes yet. Add a client, a load balancer, or a web server from the toolbar.</p>}
          <svg ref={svg} aria-label="Topology" style={{ minWidth: width, minHeight: height }}>
            <defs>
              <marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
                <path d="M0,0 L10,5 L0,10 z" fill="#9aa3b2" />
              </marker>
            </defs>
            {lab.edges.map((e) => {
              const a = byId[e.from], b = byId[e.to]
              if (!a || !b) return null
              const len = Math.hypot(b.x - a.x, b.y - a.y) || 1
              const ux = (b.x - a.x) / len, uy = (b.y - a.y) / len
              const [x1, y1, x2, y2] = [a.x + ux * R, a.y + uy * R, b.x - ux * R, b.y - uy * R]
              const h = recent(e.id)
              const failing = h.filter((x) => !x.ok).length
              const busy = h.length > DOT_LIMIT
              const label = [
                (busy || reduceMotion) && h.length > 0 && `${h.length}/s`,
                failing > 0 && `${failing} failing`,
                e.partitioned && 'partitioned',
                (e.latencyMs > 0 || e.jitterMs > 0) && `+${e.latencyMs}${e.jitterMs > 0 ? '±' + e.jitterMs : ''}ms`,
                e.dropPct > 0 && `${e.dropPct}% drop`,
                e.bandwidthKBps > 0 && `${e.bandwidthKBps} KB/s`,
              ].filter(Boolean).join(' · ')
              return (
                <g key={e.id} className={'edge' + (sel?.id === e.id ? ' selected' : '')}
                  role="button" tabIndex={0} aria-label={`Edge ${e.from} to ${e.to}${label ? ', ' + label : ''}`}
                  onClick={() => setSel({ kind: 'edge', id: e.id })} onKeyDown={activate(() => setSel({ kind: 'edge', id: e.id }))}>
                  <line x1={x1} y1={y1} x2={x2} y2={y2} className="hit" />
                  <line x1={x1} y1={y1} x2={x2} y2={y2} markerEnd="url(#arrow)" strokeWidth={busy ? Math.min(2 + h.length / 20, 10) : 2}
                    className={e.partitioned ? 'cut' : ''} />
                  {label && (
                    <text x={(x1 + x2) / 2} y={(y1 + y2) / 2 - 10} textAnchor="middle" className={failing ? 'bad' : ''}>{label}</text>
                  )}
                  {dots.current.filter((d) => d.edge === e.id).map((d, i) => {
                    const t = (now - d.t0) / DOT_MS
                    // failures are hollow so they read without color
                    return <circle key={i} r="5" cx={x1 + (x2 - x1) * t} cy={y1 + (y2 - y1) * t} className={d.ok ? 'dot' : 'dot fail'} />
                  })}
                </g>
              )
            })}
            {lab.nodes.map((n) => (
              <g key={n.id} className={`node ${n.state}` + (sel?.id === n.id ? ' selected' : '') + (connect === n.id ? ' source' : '')}
                transform={`translate(${n.x},${n.y})`}
                role="button" tabIndex={0} aria-label={`${n.id}, ${kind(n)}, ${n.state}${n.host ? `, on ${n.host}` : ''}. Arrow keys move it.`}
                onKeyDown={(ev) => {
                  const step = { ArrowLeft: [-20, 0], ArrowRight: [20, 0], ArrowUp: [0, -20], ArrowDown: [0, 20] }[ev.key]
                  if (step) {
                    ev.preventDefault()
                    return moveNode(n.id, n.x + step[0], n.y + step[1])
                  }
                  activate(() => clickNode(n.id))(ev)
                }}
                onPointerDown={(ev) => {
                  if (ev.button !== 0) return
                  const p = point(ev)
                  drag.current = { id: n.id, dx: n.x - p.x, dy: n.y - p.y, x0: p.x, y0: p.y, moved: false } // keep the grab offset
                  ev.currentTarget.setPointerCapture(ev.pointerId)
                }}
                onPointerMove={(ev) => {
                  const d = drag.current
                  if (d?.id !== n.id) return
                  const p = point(ev)
                  if (!d.moved && Math.hypot(p.x - d.x0, p.y - d.y0) < DRAG_SLOP) return
                  d.moved = true
                  moveLocal(n.id, clamp(p.x + d.dx), clamp(p.y + d.dy))
                }}
                onPointerUp={(ev) => {
                  const d = drag.current
                  drag.current = null
                  if (d?.id !== n.id) return
                  if (!d.moved) return clickNode(n.id)
                  const p = point(ev)
                  moveNode(n.id, p.x + d.dx, p.y + d.dy)
                }}
                onPointerCancel={() => (drag.current = null)}>
                <circle r={R} />
                <text y="4" textAnchor="middle" className={n.id.length > 7 ? 'long' : ''}>{n.id.length > 9 ? n.id.slice(0, 7) + '…' : n.id}</text>
                {n.id.length > 9 && <title>{n.id}</title>}
                <text y={R + 18} textAnchor="middle" className="sub">{kind(n)} · {n.state}{n.host ? ` · ${n.host}` : ''}</text>
              </g>
            ))}
          </svg>
        </div>
        <aside>
          {selNode && (
            <>
              <h2>{selNode.id}</h2>
              <p className="meta">
                {kind(selNode)} · {selNode.runtime} · <b>{selNode.state}</b>
                {selNode.port > 0 && <> · <code>{hostOf(selNode)?.addr || '127.0.0.1'}:{selNode.port}</code></>}
              </p>
              {selNode.state === 'lost' && (
                <p className="meta warn" role="status">{selNode.host} stopped sending heartbeats, so {selNode.id} counts as down. It starts again when {selNode.host} reconnects.</p>
              )}
              {(lab.hosts || []).length > 1 && <HostPicker node={selNode} hosts={lab.hosts} run={run} api={api} />}
              {selNode.volume && (
                <p className="meta">Data volume <code>nodelab-{selNode.id}</code> at <code>{selNode.volume}</code>, kept across kill and restart</p>
              )}
              <div className="row">
                <button disabled={!up} onClick={() => run(api('POST', `/nodes/${selNode.id}/kill`))}>Kill</button>
                <button disabled={!up || remote} title="Ask it to stop, so it can finish requests in flight"
                  onClick={() => run(api('POST', `/nodes/${selNode.id}/stop`))}>Stop</button>
                <button disabled={!up || remote} title="Freeze it: callers hang instead of failing"
                  onClick={() => run(api('POST', `/nodes/${selNode.id}/${selNode.state === 'paused' ? 'resume' : 'pause'}`))}>
                  {selNode.state === 'paused' ? 'Resume' : 'Pause'}
                </button>
                <button disabled={!lab.running} onClick={() => run(api('POST', `/nodes/${selNode.id}/restart`))}>Restart</button>
                {confirmDel !== selNode.id && (
                  <button className="danger" onClick={() => (selNode.volume ? setConfirmDel(selNode.id) : deleteNode(selNode.id, false))}>Delete node</button>
                )}
              </div>
              {confirmDel === selNode.id && (
                <div className="confirm" role="group" aria-label={`Delete ${selNode.id}`}>
                  <p>Delete {selNode.id}? Keep its data to get it back by adding a node with the same name. Deleted data can't be recovered.</p>
                  <div className="row">
                    <button onClick={() => deleteNode(selNode.id, false)}>Delete, keep data</button>
                    <button className="danger" onClick={() => deleteNode(selNode.id, true)}>Delete node and data</button>
                  </div>
                  <button className="link" onClick={() => setConfirmDel(null)}>Cancel</button>
                </div>
              )}
              {!lab.running && <p className="hint">Start the lab to stop, pause, kill or restart nodes.</p>}
              {lab.running && remote && <p className="hint">Stop and Pause work only for nodes on this machine for now.</p>}
              {group && <Scale key={'scale-' + selNode.id} prefix={group} size={groupSize} run={run} api={api} />}
              {selNode.role === 'load' && (
                <>
                  <h3>Load</h3>
                  <LoadSettings key={'load-' + selNode.id} node={selNode} run={run} api={api} />
                </>
              )}
              {inbound.length > 0 && (
                <>
                  <h3>Traffic in</h3>
                  <Traffic samples={inSamples} tcp={inbound.every((e) => e.tcp)} />
                </>
              )}
              {outbound.length > 0 && (
                <>
                  <h3>Traffic out</h3>
                  <Traffic samples={outSamples} tcp={outbound.every((e) => e.tcp)} />
                </>
              )}
              {!inbound.length && !outbound.length && <p className="hint">Connect {selNode.id} to see its traffic.</p>}
              <h3>Resources</h3>
              <Resources node={selNode} />
              <h3>Logs</h3>
              {nodeLog ? (
                <pre className="nodelog" ref={logBox} tabIndex={0} aria-label={`${selNode.id} logs`}
                  onScroll={(ev) => { const b = ev.currentTarget; stickToEnd.current = b.scrollHeight - b.scrollTop - b.clientHeight < 24 }}>
                  {nodeLog.split('\n').slice(-300).join('\n')}
                </pre>
              ) : (
                <p className="hint">No output yet. Logs appear here once the node starts, and are kept across restarts.</p>
              )}
              <h3>Terminal</h3>
              <Terminal key={"term-" + selNode.id} node={selNode} />
              <h3>Settings</h3>
              <Settings key={"settings-" + selNode.id} node={selNode} run={run} api={api} />
            </>
          )}
          {selEdge && (
            <>
              <h2>{selEdge.from} → {selEdge.to}</h2>
              {selEdge.tcp && (
                <p className="meta">Raw TCP into a database. Latency and jitter delay each chunk sent to {selEdge.to}, the bandwidth cap applies both ways, drops refuse new connections, and a partition cuts open ones.</p>
              )}
              <label>Added latency (ms)
                <input type="number" min="0" max="60000" step="50" value={selEdge.latencyMs}
                  onChange={(ev) => setFaults(selEdge, { latencyMs: +ev.target.value || 0 })} />
              </label>
              <label>Jitter (± ms)
                <input type="number" min="0" max="60000" step="10" value={selEdge.jitterMs}
                  onChange={(ev) => setFaults(selEdge, { jitterMs: +ev.target.value || 0 })} />
              </label>
              <label>{selEdge.tcp ? 'Refused connections (%)' : 'Dropped messages (%)'}
                <input type="number" min="0" max="100" value={selEdge.dropPct}
                  onChange={(ev) => setFaults(selEdge, { dropPct: +ev.target.value || 0 })} />
              </label>
              <label>Bandwidth cap (KB/s, 0 for none)
                <input type="number" min="0" max="1000000" step="10" value={selEdge.bandwidthKBps}
                  onChange={(ev) => setFaults(selEdge, { bandwidthKBps: +ev.target.value || 0 })} />
              </label>
              <label className="check">
                <input type="checkbox" checked={selEdge.partitioned} onChange={(ev) => setFaults(selEdge, { partitioned: ev.target.checked })} />
                Partitioned (drop everything)
              </label>
              <div className="row">
                <button className="danger" onClick={() => remove('edge', selEdge.id)}>Delete edge</button>
              </div>
              <h3>Messages</h3>
              {(logs.current[selEdge.id] || []).length === 0 && (
                <p className="hint">{selEdge.tcp ? 'No connections yet.' : 'No messages yet.'}</p>
              )}
              <ol className="log">
                {(logs.current[selEdge.id] || []).map((m, i) => (
                  <li key={i} className={isOk(m.status) ? '' : 'fail'}>{describe(m)}</li>
                ))}
              </ol>
            </>
          )}
          {!selNode && !selEdge && (
            <>
              <p className="hint">Select a node or an edge to inspect it. Press Start to run the lab. <kbd>Del</kbd> deletes what you select; <kbd>Ctrl</kbd>+<kbd>Z</kbd> brings it back.</p>
              <ul className="legend">
                <li><svg width="12" height="12" aria-hidden="true"><circle cx="6" cy="6" r="5" className="dot" /></svg> Message succeeded</li>
                <li><svg width="12" height="12" aria-hidden="true"><circle cx="6" cy="6" r="4.5" className="dot fail" /></svg> Message failed or dropped</li>
                <li><svg width="24" height="12" aria-hidden="true"><line x1="0" y1="6" x2="24" y2="6" className="cut" /></svg> Partitioned edge</li>
              </ul>
              <LabFiles run={run} />
              <Machines hosts={lab.hosts || []} nodes={lab.nodes} />
            </>
          )}
        </aside>
      </main>
      <div className="toasts" role="status">
        {toast && (
          <p className="toast">
            {toast}
            {toast.startsWith('Deleted') && <button onClick={() => keys.current.restore()}>Undo <kbd>Ctrl</kbd>+<kbd>Z</kbd></button>}
          </p>
        )}
      </div>
    </div>
  )
}
