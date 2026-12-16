import { useEffect, useRef, useState } from 'react'

const replaceOk = (what) =>
  window.confirm(`Replace the current lab with ${what}? The lab stops, and the current design is lost unless you saved it. Data volumes are kept.`)

const load = (path, body) =>
  fetch('/api' + path, { method: body === undefined ? 'POST' : 'PUT', body }).then(async (r) => {
    if (!r.ok) throw new Error(await r.text())
  })

// Save and open *.nodelab.yaml files, and start from a shipped template.
export function LabFiles({ run }) {
  const [templates, setTemplates] = useState([])
  const picker = useRef(null)
  useEffect(() => {
    fetch('/api/templates').then((r) => r.json()).then(setTemplates, () => {})
  }, [])

  const open = (ev) => {
    const file = ev.target.files[0]
    ev.target.value = '' // so picking the same file again still fires
    if (file && replaceOk(file.name)) run(file.text().then((text) => load('/topology', text)))
  }

  return (
    <>
      <h3>Lab file</h3>
      <p className="hint">Saves nodes, edges and faults as YAML you can keep in git or edit by hand.</p>
      <div className="row">
        <a className="button" href="/api/topology" download="lab.nodelab.yaml">Save</a>
        <button onClick={() => picker.current.click()}>Open…</button>
        <input ref={picker} type="file" accept=".yaml,.yml" hidden onChange={open} />
      </div>
      <h3>Templates</h3>
      <ul className="templates">
        {templates.map((t) => (
          <li key={t.name}>
            <div>
              <b>{t.name}</b>{t.needsDocker && <span className="tag">needs Docker</span>}
              <p className="hint">{t.description}</p>
            </div>
            <button onClick={() => replaceOk(`the ${t.name} template`) && run(load(`/templates/${t.name}`))}
              aria-label={`Load the ${t.name} template`}>Load</button>
          </li>
        ))}
      </ul>
    </>
  )
}
