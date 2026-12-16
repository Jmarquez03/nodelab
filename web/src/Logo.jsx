// The nodelab mark: five nodes whose edges spell N and L. The last node is green, as a running node is.
export const EDGES = 'M15 24V76M19 23 46 77M50 24V76M59 85H76'
export const NODES = [[15, 15], [50, 15], [15, 85], [50, 85]]

export default function Logo({ size = 22 }) {
  return (
    <svg className="logo" width={size} height={size} viewBox="0 0 100 100" aria-hidden="true">
      <path d={EDGES} fill="none" stroke="currentColor" strokeWidth="5" strokeLinecap="round" />
      {NODES.map(([x, y]) => <circle key={x + ',' + y} cx={x} cy={y} r="9" fill="currentColor" />)}
      <circle cx="85" cy="85" r="9" fill="#3ec27a" />
    </svg>
  )
}
