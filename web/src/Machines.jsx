import { useEffect, useState } from 'react'

const gb = (mb) => (mb ? `${(mb / 1024).toFixed(0)} GB` : '? GB')

// Machines lists this one and every joined agent, with the command that joins another.
export function Machines({ hosts, nodes }) {
  const [join, setJoin] = useState('')
  useEffect(() => {
    fetch('/api/join').then((r) => r.json()).then((j) => setJoin(j.command || '')).catch(() => {})
  }, [])
  return (
    <>
      <h3>Machines</h3>
      <ul className="hosts">
        {hosts.map((h) => {
          const count = nodes.filter((n) => (h.local ? !n.host || n.host === h.name : n.host === h.name)).length
          return (
            <li key={h.name} className={h.lost ? 'lost' : ''}>
              <b>{h.name}</b> <span className={'tag' + (h.lost ? ' bad' : '')}>{h.local ? 'this machine' : h.lost ? 'lost' : 'connected'}</span>
              <span className="hint">
                {h.cpus} CPUs · {gb(h.memMB)} · {h.docker ? 'Docker' : 'no Docker'} · {count} {count === 1 ? 'node' : 'nodes'}
                {h.addr && <> · {h.addr}</>}
              </span>
            </li>
          )
        })}
      </ul>
      {join ? (
        <>
          <p className="hint">Add a machine: run this there with the same nodelab.exe, then pick it under "Runs on" for a node.</p>
          <pre className="nodelog join" tabIndex={0} aria-label="Join command">{join}</pre>
        </>
      ) : (
        <p className="hint">The agent port is off, so other machines can't join. The server's log says why.</p>
      )}
    </>
  )
}

// HostPicker moves a node to another machine. Only shown once a second machine has joined.
export function HostPicker({ node, hosts, run, api }) {
  const local = hosts.find((h) => h.local)
  const value = !node.host || node.host === local?.name ? '' : node.host
  return (
    <label>Runs on
      <select value={value} onChange={(ev) => run(api('POST', `/nodes/${node.id}/host`, { host: ev.target.value }))}>
        <option value="">{local ? `${local.name} (this machine)` : 'This machine'}</option>
        {hosts.filter((h) => !h.local).map((h) => (
          <option key={h.name} value={h.name}>{h.name}{h.lost ? ' (lost)' : ''}</option>
        ))}
        {value && !hosts.some((h) => h.name === value) && <option value={value}>{value} (never joined)</option>}
      </select>
    </label>
  )
}
