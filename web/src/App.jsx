import { useEffect, useRef, useState } from 'react'

const R = 28 // node radius
const DOT_MS = 700 // how long a message dot takes to cross an edge
const DOT_LIMIT = 20 // above this many msgs/s an edge shows thickness + rate instead of dots
const ROLES = ['client', 'lb', 'web']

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
  const [sel, setSel] = useState(null) // { kind: 'node' | 'edge', id }
  const [connect, setConnect] = useState(undefined) // undefined: off, null: pick source, id: pick target
  const [err, setErr] = useState('')
  const [, setFrame] = useState(0)
  const dots = useRef([]) // { edge, t0, ok }
  const hits = useRef({}) // edge id -> message timestamps
  const logs = useRef({}) // edge id -> latest messages, newest first
  const drag = useRef(null)
  const dragged = useRef(false)
  const svg = useRef(null)

  useEffect(() => {
    const es = new EventSource('/api/events')
    es.onmessage = (ev) => {
      const e = JSON.parse(ev.data)
      if (e.type === 'state') return setLab(e.state)
      const now = performance.now()
      const h = (hits.current[e.edge] = (hits.current[e.edge] || []).filter((t) => now - t < 1000))
      h.push(now)
      if (h.length <= DOT_LIMIT) dots.current.push({ edge: e.edge, t0: now, ok: e.status >= 200 && e.status < 400 })
      const log = (logs.current[e.edge] = logs.current[e.edge] || [])
      log.unshift(e)
      log.length = Math.min(log.length, 30)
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
  const rate = (id) => (hits.current[id] || []).filter((t) => now - t < 1000).length

  const point = (ev) => {
    const r = svg.current.getBoundingClientRect()
    return { x: ev.clientX - r.left, y: ev.clientY - r.top }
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
    run(api('POST', '/nodes', { id: role + i, role, runtime: lab.defaultRuntime, x: 80 + Math.random() * 500, y: 80 + Math.random() * 350 }))
  }

  const selNode = sel?.kind === 'node' && byId[sel.id]
  const selEdge = sel?.kind === 'edge' && lab.edges.find((e) => e.id === sel.id)
  const setFaults = (e, patch) => run(api('PUT', `/edges/${e.id}/faults`, { latencyMs: e.latencyMs, dropPct: e.dropPct, partitioned: e.partitioned, ...patch }))

  return (
    <div className="app">
      <header>
        <strong>nodelab</strong>
        <button className={lab.running ? 'stop' : 'start'} onClick={() => run(api('POST', lab.running ? '/stop' : '/start'))}>
          {lab.running ? 'Stop' : 'Start'}
        </button>
        <span className="sep" />
        {ROLES.map((r) => (
          <button key={r} onClick={() => addNode(r)}>+ {r}</button>
        ))}
        <button aria-pressed={connect !== undefined} onClick={() => setConnect(connect === undefined ? null : undefined)}>
          {connect === undefined ? 'Connect' : connect === null ? 'Pick caller…' : `${connect} → pick target…`}
        </button>
        <span className="hint">New nodes run as {lab.defaultRuntime === 'docker' ? 'Docker containers' : 'processes'}</span>
        {err && <span className="err" role="alert">{err}</span>}
      </header>
      <main>
        <svg
          ref={svg}
          onPointerMove={(ev) => {
            if (!drag.current) return
            const p = point(ev)
            drag.current.moved = true
            setLab((s) => ({ ...s, nodes: s.nodes.map((n) => (n.id === drag.current.id ? { ...n, x: p.x, y: p.y } : n)) }))
          }}
          onPointerUp={(ev) => {
            const d = drag.current
            drag.current = null
            dragged.current = !!d?.moved // swallow the click that ends a drag
            if (d?.moved) {
              const p = point(ev)
              run(api('POST', `/nodes/${d.id}/move`, { x: p.x, y: p.y }))
            }
          }}
        >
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
            const r = rate(e.id)
            const busy = r > DOT_LIMIT
            const faults = [e.partitioned && 'partitioned', e.latencyMs && `+${e.latencyMs}ms`, e.dropPct && `${e.dropPct}% drop`].filter(Boolean)
            return (
              <g key={e.id} className={'edge' + (sel?.id === e.id ? ' selected' : '')} onClick={() => setSel({ kind: 'edge', id: e.id })}>
                <line x1={x1} y1={y1} x2={x2} y2={y2} className="hit" />
                <line x1={x1} y1={y1} x2={x2} y2={y2} markerEnd="url(#arrow)" strokeWidth={busy ? Math.min(2 + r / 20, 10) : 2}
                  className={e.partitioned ? 'cut' : ''} />
                {(busy || faults.length > 0) && (
                  <text x={(x1 + x2) / 2} y={(y1 + y2) / 2 - 8} textAnchor="middle">
                    {[busy && `${r}/s`, ...faults].filter(Boolean).join(' · ')}
                  </text>
                )}
                {dots.current.filter((d) => d.edge === e.id).map((d, i) => {
                  const t = (now - d.t0) / DOT_MS
                  return <circle key={i} r="5" cx={x1 + (x2 - x1) * t} cy={y1 + (y2 - y1) * t} className={d.ok ? 'dot' : 'dot fail'} />
                })}
              </g>
            )
          })}
          {lab.nodes.map((n) => (
            <g key={n.id} className={`node ${n.state}` + (sel?.id === n.id ? ' selected' : '')} transform={`translate(${n.x},${n.y})`}
              role="button" tabIndex={0} aria-label={`${n.id}, ${n.role || 'custom'}, ${n.state}`}
              onKeyDown={(ev) => ev.key === 'Enter' && clickNode(n.id)}
              onPointerDown={() => { drag.current = { id: n.id, moved: false } }}
              onClick={() => !dragged.current && clickNode(n.id)}>
              <circle r={R} />
              <text y="4" textAnchor="middle">{n.id}</text>
              <text y={R + 16} textAnchor="middle" className="sub">{n.role || 'custom'} · {n.state}</text>
            </g>
          ))}
        </svg>
        <aside>
          {selNode && (
            <>
              <h2>{selNode.id}</h2>
              <p>{selNode.role || 'custom'} · {selNode.runtime} · <b>{selNode.state}</b></p>
              <div className="row">
                <button disabled={selNode.state !== 'running'} onClick={() => run(api('POST', `/nodes/${selNode.id}/kill`))}>Kill</button>
                <button disabled={!lab.running} onClick={() => run(api('POST', `/nodes/${selNode.id}/restart`))}>Restart</button>
                <button onClick={() => { setSel(null); run(api('DELETE', `/nodes/${selNode.id}`)) }}>Delete</button>
              </div>
            </>
          )}
          {selEdge && (
            <>
              <h2>{selEdge.from} → {selEdge.to}</h2>
              <label>Latency (ms)
                <input type="number" min="0" max="60000" step="50" value={selEdge.latencyMs}
                  onChange={(ev) => setFaults(selEdge, { latencyMs: +ev.target.value || 0 })} />
              </label>
              <label>Drop (%)
                <input type="number" min="0" max="100" value={selEdge.dropPct}
                  onChange={(ev) => setFaults(selEdge, { dropPct: +ev.target.value || 0 })} />
              </label>
              <label className="check">
                <input type="checkbox" checked={selEdge.partitioned} onChange={(ev) => setFaults(selEdge, { partitioned: ev.target.checked })} />
                Partitioned
              </label>
              <button onClick={() => { setSel(null); run(api('DELETE', `/edges/${selEdge.id}`)) }}>Delete edge</button>
              <h3>Messages</h3>
              <ol className="log">
                {(logs.current[selEdge.id] || []).map((m, i) => (
                  <li key={i} className={m.status >= 200 && m.status < 400 ? '' : 'fail'}>
                    {m.method} {m.path} → {m.status || 'dropped'} · {m.ms}ms
                  </li>
                ))}
              </ol>
            </>
          )}
          {!selNode && !selEdge && <p className="hint">Select a node or an edge. Press Start to run the lab.</p>}
        </aside>
      </main>
    </div>
  )
}
