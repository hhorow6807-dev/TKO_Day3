import { useEffect, useState, useCallback } from 'react'
import './App.css'

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------
interface Transaction {
  transaction_id: string
  user_id: string
  risk_score: number
  risk_label: 'RED' | 'YELLOW'
  automated_action: string
  explanation: string
  flagged_at: string
  final_decision: string | null
}

interface Stats {
  total: number
  red_count: number
  yellow_count: number
  avg_score: number
  pending_count: number
  confirmed_fraud: number
  cleared: number
}

// ---------------------------------------------------------------------------
// API helpers
// ---------------------------------------------------------------------------
async function fetchQueue(): Promise<Transaction[]> {
  const r = await fetch('/api/queue')
  if (!r.ok) throw new Error(await r.text())
  const data = await r.json()
  return data.transactions
}

async function fetchStats(): Promise<Stats> {
  const r = await fetch('/api/stats')
  if (!r.ok) throw new Error(await r.text())
  return r.json()
}

async function decide(txId: string, decision: 'CLEARED' | 'CONFIRMED_FRAUD') {
  const r = await fetch(`/api/decide/${txId}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ decision }),
  })
  if (!r.ok) throw new Error(await r.text())
  return r.json()
}

// ---------------------------------------------------------------------------
// Components
// ---------------------------------------------------------------------------
function KpiBar({ stats }: { stats: Stats | null }) {
  if (!stats) return <div className="kpi-bar loading">Loading stats...</div>
  return (
    <div className="kpi-bar">
      <div className="kpi kpi-pending">
        <span className="kpi-value">{stats.pending_count}</span>
        <span className="kpi-label">Pending Review</span>
      </div>
      <div className="kpi kpi-red">
        <span className="kpi-value">{stats.red_count}</span>
        <span className="kpi-label">RED (Block)</span>
      </div>
      <div className="kpi kpi-yellow">
        <span className="kpi-value">{stats.yellow_count}</span>
        <span className="kpi-label">YELLOW (Review)</span>
      </div>
      <div className="kpi kpi-score">
        <span className="kpi-value">{(stats.avg_score ?? 0).toFixed(3)}</span>
        <span className="kpi-label">Avg Risk Score</span>
      </div>
      <div className="kpi kpi-fraud">
        <span className="kpi-value">{stats.confirmed_fraud}</span>
        <span className="kpi-label">Confirmed Fraud</span>
      </div>
      <div className="kpi kpi-cleared">
        <span className="kpi-value">{stats.cleared}</span>
        <span className="kpi-label">Cleared</span>
      </div>
    </div>
  )
}

function TxRow({
  tx,
  onDecide,
  deciding,
}: {
  tx: Transaction
  onDecide: (id: string, d: 'CLEARED' | 'CONFIRMED_FRAUD') => void
  deciding: boolean
}) {
  const rowClass = tx.risk_label === 'RED' ? 'tx-row row-red' : 'tx-row row-yellow'
  const score = (tx.risk_score ?? 0).toFixed(3)
  const flaggedAt = tx.flagged_at
    ? new Date(tx.flagged_at).toLocaleTimeString()
    : '-'

  return (
    <tr className={rowClass}>
      <td className="col-label">
        <span className={`badge badge-${tx.risk_label.toLowerCase()}`}>{tx.risk_label}</span>
      </td>
      <td className="col-score">{score}</td>
      <td className="col-action">{tx.automated_action}</td>
      <td className="col-txid" title={tx.transaction_id}>
        {tx.transaction_id.slice(0, 8)}...
      </td>
      <td className="col-user" title={tx.user_id}>
        {tx.user_id.slice(0, 8)}...
      </td>
      <td className="col-time">{flaggedAt}</td>
      <td className="col-explanation">{tx.explanation}</td>
      <td className="col-actions">
        <button
          className="btn btn-fraud"
          disabled={deciding}
          onClick={() => onDecide(tx.transaction_id, 'CONFIRMED_FRAUD')}
        >
          Confirm Fraud
        </button>
        <button
          className="btn btn-clear"
          disabled={deciding}
          onClick={() => onDecide(tx.transaction_id, 'CLEARED')}
        >
          Release
        </button>
      </td>
    </tr>
  )
}

// ---------------------------------------------------------------------------
// Main App
// ---------------------------------------------------------------------------
export default function App() {
  const [queue, setQueue] = useState<Transaction[]>([])
  const [stats, setStats] = useState<Stats | null>(null)
  const [deciding, setDeciding] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [lastRefresh, setLastRefresh] = useState<Date>(new Date())

  const refresh = useCallback(async () => {
    try {
      const [q, s] = await Promise.all([fetchQueue(), fetchStats()])
      setQueue(q)
      setStats(s)
      setLastRefresh(new Date())
      setError(null)
    } catch (e) {
      setError(String(e))
    }
  }, [])

  useEffect(() => {
    refresh()
    const id = setInterval(refresh, 5000)
    return () => clearInterval(id)
  }, [refresh])

  const handleDecide = async (txId: string, decision: 'CLEARED' | 'CONFIRMED_FRAUD') => {
    setDeciding(txId)
    try {
      await decide(txId, decision)
      await refresh()
    } catch (e) {
      setError(String(e))
    } finally {
      setDeciding(null)
    }
  }

  return (
    <div className="app">
      <header className="app-header">
        <div className="header-left">
          <h1>TKO Live Fraud Queue</h1>
          <span className="subtitle">Real-time transaction triage · Databricks + Claude AI</span>
        </div>
        <div className="header-right">
          <span className="refresh-info">
            Auto-refresh · Last: {lastRefresh.toLocaleTimeString()}
          </span>
          <button className="btn btn-refresh" onClick={refresh}>
            Refresh
          </button>
        </div>
      </header>

      <KpiBar stats={stats} />

      {error && (
        <div className="error-banner">
          {error}
        </div>
      )}

      <main className="queue-container">
        {queue.length === 0 ? (
          <div className="empty-state">
            <p>No pending transactions - queue is clear!</p>
          </div>
        ) : (
          <table className="queue-table">
            <thead>
              <tr>
                <th>Label</th>
                <th>Score</th>
                <th>Action</th>
                <th>Tx ID</th>
                <th>User ID</th>
                <th>Flagged At</th>
                <th>AI Explanation</th>
                <th>Decision</th>
              </tr>
            </thead>
            <tbody>
              {queue.map((tx) => (
                <TxRow
                  key={tx.transaction_id}
                  tx={tx}
                  onDecide={handleDecide}
                  deciding={deciding === tx.transaction_id}
                />
              ))}
            </tbody>
          </table>
        )}
      </main>
    </div>
  )
}
