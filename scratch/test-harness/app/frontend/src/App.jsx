const { useState, useEffect } = React;

const API_BASE = "/api";

function useApi(endpoint) {
  const [data, setData] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);

  useEffect(() => {
    fetch(`${API_BASE}${endpoint}`)
      .then((res) => {
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        return res.json();
      })
      .then(setData)
      .catch((e) => setError(e.message))
      .finally(() => setLoading(false));
  }, [endpoint]);

  return { data, loading, error };
}

function num(v) {
  const n = Number(v);
  return isNaN(n) ? 0 : n;
}

function fmt(n) {
  n = num(n);
  return n >= 1e6
    ? `$${(n / 1e6).toFixed(1)}M`
    : n >= 1e3
      ? `$${(n / 1e3).toFixed(1)}K`
      : `$${n.toFixed(2)}`;
}

function KpiCard({ title, value, subtitle }) {
  return (
    <div className="kpi-card">
      <div className="kpi-title">{title}</div>
      <div className="kpi-value">{value}</div>
      {subtitle && <div className="kpi-subtitle">{subtitle}</div>}
    </div>
  );
}

function DataTable({ columns, rows }) {
  if (!rows || rows.length === 0) return <p className="empty">No data</p>;
  return (
    <table>
      <thead>
        <tr>
          {columns.map((col) => (
            <th key={col.key}>{col.label}</th>
          ))}
        </tr>
      </thead>
      <tbody>
        {rows.map((row, i) => (
          <tr key={i}>
            {columns.map((col) => (
              <td key={col.key}>{col.format ? col.format(row[col.key]) : row[col.key]}</td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function ChatPanel() {
  const [messages, setMessages] = useState([]);
  const [input, setInput] = useState("");
  const [sending, setSending] = useState(false);

  const sendMessage = async () => {
    if (!input.trim() || sending) return;
    const userMsg = { role: "user", content: input };
    setMessages((prev) => [...prev, userMsg]);
    setInput("");
    setSending(true);

    try {
      const res = await fetch(`${API_BASE}/chat`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ message: input }),
      });
      const data = await res.json();
      setMessages((prev) => [
        ...prev,
        { role: "assistant", content: data.response || data.error || "No response" },
      ]);
    } catch (e) {
      setMessages((prev) => [...prev, { role: "assistant", content: `Error: ${e.message}` }]);
    } finally {
      setSending(false);
    }
  };

  return (
    <div className="chat-panel">
      <h3>AI Analytics Assistant</h3>
      <div className="chat-messages">
        {messages.length === 0 && (
          <p className="empty">Ask questions about products, orders, or customers...</p>
        )}
        {messages.map((msg, i) => (
          <div key={i} className={`chat-msg ${msg.role}`}>
            <strong>{msg.role === "user" ? "You" : "Assistant"}:</strong> {msg.content}
          </div>
        ))}
      </div>
      <div className="chat-input">
        <input
          type="text"
          value={input}
          onChange={(e) => setInput(e.target.value)}
          onKeyDown={(e) => e.key === "Enter" && sendMessage()}
          placeholder="Ask a question..."
          disabled={sending}
        />
        <button onClick={sendMessage} disabled={sending}>
          {sending ? "..." : "Send"}
        </button>
      </div>
    </div>
  );
}

function OverviewTab() {
  const { data: orders, loading: ordersLoading } = useApi("/analytics/orders");
  const { data: regions, loading: regionsLoading } = useApi("/analytics/regions");
  const { data: products, loading: productsLoading } = useApi("/products?limit=10");

  const totalRevenue = orders
    ? orders.reduce((sum, r) => sum + num(r.daily_revenue), 0)
    : 0;
  const totalOrders = orders
    ? orders.reduce((sum, r) => sum + num(r.daily_orders), 0)
    : 0;
  const avgOrderValue = totalOrders > 0 ? totalRevenue / totalOrders : 0;

  return (
    <div>
      <div className="kpi-row">
        <KpiCard
          title="Total Revenue"
          value={ordersLoading ? "..." : fmt(totalRevenue)}
        />
        <KpiCard
          title="Total Orders"
          value={ordersLoading ? "..." : totalOrders.toLocaleString()}
        />
        <KpiCard
          title="Avg Order Value"
          value={ordersLoading ? "..." : fmt(avgOrderValue)}
        />
      </div>

      <h3>Top Products</h3>
      {productsLoading ? (
        <p>Loading...</p>
      ) : (
        <DataTable
          columns={[
            { key: "name", label: "Product" },
            { key: "category", label: "Category" },
            { key: "total_revenue", label: "Revenue", format: (v) => fmt(v) },
            { key: "total_sold", label: "Units Sold", format: (v) => num(v).toLocaleString() },
            { key: "avg_rating", label: "Rating", format: (v) => v ? num(v).toFixed(1) : "N/A" },
          ]}
          rows={products || []}
        />
      )}

      <h3>Regional Performance</h3>
      {regionsLoading ? (
        <p>Loading...</p>
      ) : (
        <DataTable
          columns={[
            { key: "region", label: "Region" },
            { key: "customer_count", label: "Customers", format: (v) => num(v).toLocaleString() },
            { key: "total_orders", label: "Orders", format: (v) => num(v).toLocaleString() },
            { key: "total_revenue", label: "Revenue", format: (v) => fmt(v) },
          ]}
          rows={regions || []}
        />
      )}
    </div>
  );
}

function BookmarksTab() {
  const [bookmarks, setBookmarks] = useState([]);
  const [name, setName] = useState("");
  const [query, setQuery] = useState("");
  const [loading, setLoading] = useState(true);

  const fetchBookmarks = () => {
    fetch(`${API_BASE}/state/bookmarks`)
      .then((r) => r.json())
      .then(setBookmarks)
      .catch(() => setBookmarks([]))
      .finally(() => setLoading(false));
  };

  useEffect(fetchBookmarks, []);

  const addBookmark = async () => {
    if (!name.trim() || !query.trim()) return;
    await fetch(`${API_BASE}/state/bookmarks`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ name, query }),
    });
    setName("");
    setQuery("");
    fetchBookmarks();
  };

  const deleteBookmark = async (id) => {
    await fetch(`${API_BASE}/state/bookmarks/${id}`, { method: "DELETE" });
    fetchBookmarks();
  };

  return (
    <div>
      <h3>Saved Queries</h3>
      <div className="bookmark-form">
        <input placeholder="Name" value={name} onChange={(e) => setName(e.target.value)} />
        <input placeholder="SQL Query" value={query} onChange={(e) => setQuery(e.target.value)} />
        <button onClick={addBookmark}>Save</button>
      </div>
      {loading ? (
        <p>Loading...</p>
      ) : bookmarks.length === 0 ? (
        <p className="empty">No saved queries yet. Bookmarks are stored in Lakebase.</p>
      ) : (
        <DataTable
          columns={[
            { key: "name", label: "Name" },
            { key: "query", label: "Query" },
            { key: "created_at", label: "Saved" },
            {
              key: "id",
              label: "",
              format: (id) => (
                <button className="btn-sm" onClick={() => deleteBookmark(id)}>
                  Delete
                </button>
              ),
            },
          ]}
          rows={bookmarks}
        />
      )}
    </div>
  );
}

function App() {
  const [tab, setTab] = useState("overview");
  const { data: info } = useApi("/info");
  const { data: health } = useApi("/../health");

  return (
    <div className="app">
      <header>
        <h1>Test Harness - E-Commerce Analytics</h1>
        <div className="health">
          {health ? (
            <span className={`badge ${health.status === "healthy" ? "green" : "yellow"}`}>
              {health.status}
            </span>
          ) : (
            <span className="badge gray">checking...</span>
          )}
          {info && <span className="catalog">Catalog: {info.catalog}</span>}
        </div>
      </header>

      <nav>
        {["overview", "chat", "bookmarks"].map((t) => (
          <button key={t} className={tab === t ? "active" : ""} onClick={() => setTab(t)}>
            {t.charAt(0).toUpperCase() + t.slice(1)}
          </button>
        ))}
      </nav>

      <main>
        {tab === "overview" && <OverviewTab />}
        {tab === "chat" && <ChatPanel />}
        {tab === "bookmarks" && <BookmarksTab />}
      </main>
    </div>
  );
}
