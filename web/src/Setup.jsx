import { useEffect, useRef, useState } from 'react'

const JOBS = {
  docker: 'Installing Docker Desktop',
  image: 'Downloading the workload image',
  firewall: 'Adding the firewall rule',
}

// Setup is the first-run wizard: get Docker going (or choose processes), allow other machines, pick a starter lab.
export function Setup({ templates, onClose, api }) {
  const box = useRef(null)
  const [s, setS] = useState(null)
  const [runtime, setRuntime] = useState(null)
  const [template, setTemplate] = useState('web-tier')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')

  const check = () => fetch('/api/setup').then((r) => r.json()).then(setS).catch(() => {})
  useEffect(() => {
    box.current?.showModal()
    check()
  }, [])
  useEffect(() => {
    if (!s?.job?.running) return
    const t = setTimeout(check, 1500) // follow a running job
    return () => clearTimeout(t)
  }, [s])

  const dockerReady = s?.dockerRunning && s?.image
  const rt = runtime ?? (s ? (dockerReady ? s.runtime : 'process') : null)
  const job = (name) => api('POST', `/setup/jobs/${name}`).then(check, (e) => setError(e.message))
  const finish = async () => {
    setBusy(true)
    try {
      await api('POST', '/setup/finish', { runtime: rt, template: rt === 'process' && needsDocker(template) ? '' : template })
      onClose()
    } catch (e) {
      setError(e.message)
    }
    setBusy(false)
  }
  const needsDocker = (name) => templates.find((t) => t.name === name)?.needsDocker
  const running = s?.job?.running

  return (
    <dialog ref={box} className="setup" aria-labelledby="setup-title" onClose={onClose}>
      <h2 id="setup-title">Set up nodelab</h2>
      {!s ? (
        <p className="hint" role="status">Checking this machine… (a few seconds if Docker is installed but stopped)</p>
      ) : (
        <>
          <section>
            <h3>1. Docker</h3>
            {!s.dockerInstalled && (
              <>
                <p>Nodes run best as Docker containers, and databases need them. Docker Desktop is free for personal use, education and small businesses (under 250 employees and $10M revenue); larger companies need a paid plan.</p>
                <button disabled={running} onClick={() => job('docker')}>Install Docker Desktop</button>
                <p className="hint">Windows asks for admin, and you may need to restart. Then open Docker Desktop and come back.</p>
              </>
            )}
            {s.dockerInstalled && !s.dockerRunning && <p>Docker is installed but not running. Open Docker Desktop, wait until it says it's running, then check again.</p>}
            {s.dockerRunning && !s.image && (
              <>
                <p>Docker is running. nodelab needs its workload image (about 15 MB).</p>
                <button disabled={running} onClick={() => job('image')}>Download the image</button>
              </>
            )}
            {dockerReady && <p className="ok">✓ Docker and the workload image are ready.</p>}
          </section>

          <section>
            <h3>2. Run nodes as</h3>
            <label className="check">
              <input type="radio" name="rt" checked={rt === 'docker'} disabled={!dockerReady} onChange={() => setRuntime('docker')} />
              Docker containers {!dockerReady && <span className="hint">(needs step 1)</span>}
            </label>
            <label className="check">
              <input type="radio" name="rt" checked={rt === 'process'} onChange={() => setRuntime('process')} />
              Processes on this machine <span className="hint">(no Docker; no databases, limits or terminal)</span>
            </label>
          </section>

          <section>
            <h3>3. Other machines <span className="hint">(optional)</span></h3>
            {s.firewall ? (
              <p className="ok">✓ Windows Firewall lets other machines on your private network join.</p>
            ) : (
              <>
                <p>To add a second PC later, Windows Firewall has to let it reach this one on your private network.</p>
                <button disabled={running} onClick={() => job('firewall')}>Allow through the firewall</button>
                <p className="hint">Windows asks for admin. Skip this if you'll only use this machine.</p>
              </>
            )}
          </section>

          {s.job && (
            <section aria-live="polite">
              <p className={s.job.error ? 'bad' : ''}>
                {JOBS[s.job.name] || s.job.name}: {s.job.running ? 'working…' : s.job.error ? `failed (${s.job.error})` : 'done'}
              </p>
              {s.job.output && <pre className="nodelog">{s.job.output}</pre>}
            </section>
          )}
          <button className="link" disabled={running} onClick={() => { setS(null); check() }}>Check again</button>

          <section>
            <h3>4. Start with</h3>
            {templates.map((t) => {
              const off = rt === 'process' && t.needsDocker
              return (
                <label key={t.name} className="check template">
                  <input type="radio" name="tpl" checked={template === t.name && !off} disabled={off} onChange={() => setTemplate(t.name)} />
                  <span><b>{t.name}</b> {off && <span className="hint">(needs Docker)</span>}<br /><span className="hint">{t.description}</span></span>
                </label>
              )
            })}
          </section>

          {error && <p className="bad" role="alert">{error}</p>}
          <div className="row">
            <button className="start" disabled={busy || running || !rt} onClick={finish}>Finish</button>
            <button onClick={() => box.current?.close()}>Not now</button>
          </div>
        </>
      )}
    </dialog>
  )
}
