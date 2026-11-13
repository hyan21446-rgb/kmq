import '@ant-design/v5-patch-for-react-19'
import { Component, StrictMode, useEffect, useState, useCallback } from 'react'
import { createRoot } from 'react-dom/client'
import {
  ApiOutlined, AlertOutlined, DatabaseOutlined, TeamOutlined, FileSearchOutlined,
  ReloadOutlined,
} from '@ant-design/icons'
import {
  Layout, Menu, Card, Table, Tag, Statistic, Row, Col, Space,
  Button, Typography, Popconfirm, message, Tooltip,
} from 'antd'
import './index.css'

const { Header, Sider, Content, Footer } = Layout

class ErrorBoundary extends Component {
  constructor(props) {
    super(props)
    this.state = { error: null }
  }

  static getDerivedStateFromError(error) {
    return { error }
  }

  render() {
    if (this.state.error) {
      return (
        <Card size="small" style={{ margin: 24 }}>
          <Title level={5}>Something broke while rendering</Title>
          <pre style={{ whiteSpace: 'pre-wrap' }}>{String(this.state.error?.stack || this.state.error)}</pre>
        </Card>
      )
    }
    return this.props.children
  }
}
const { Title, Text } = Typography

const api = (path, opts) => fetch(`/api${path}`, {
  headers: { 'Content-Type': 'application/json' }, ...opts,
}).then(async (r) => {
  if (!r.ok) throw new Error((await r.text()) || r.statusText)
  const t = await r.text()
  return t ? JSON.parse(t) : null
})

function usePoll(fn, ms, deps) {
  const [data, setData] = useState(null)
  const [err, setErr] = useState(null)
  const [loading, setLoading] = useState(true)
  const run = useCallback(() => {
    fn().then((d) => { setData(d); setErr(null) })
      .catch((e) => setErr(String(e.message || e)))
      .finally(() => setLoading(false))
  }, deps)
  useEffect(() => {
    run()
    if (!ms) return undefined
    const h = setInterval(run, ms)
    return () => clearInterval(h)
  }, [run, ms])
  return { data, err, loading, refresh: run }
}

function Overview() {
  const { data, err, loading, refresh } = usePoll(() => api('/overview'), 5000, [])
  return (
    <Space orientation="vertical" size="middle" style={{ width: '100%' }}>
      <Row gutter={[16, 16]}>
        {[
          ['Brokers up', data?.brokersUp ?? '-', data?.brokersUp === 0 ? 'red' : 'green'],
          ['Brokers', data?.brokers ?? '-'],
          ['Topics', data?.topics ?? '-'],
          ['Under-replicated', data?.underReplicated ?? '-', data?.underReplicated > 0 ? 'orange' : 'green'],
          ['Leaderless', data?.leaderless ?? '-', data?.leaderless > 0 ? 'red' : 'green'],
          ['Controller', data?.controller ?? '-'],
        ].map(([k, v, c]) => (
          <Col key={k} xs={24} sm={12} md={8} lg={4}>
            <Card size="small">
              <Statistic title={k} value={v}
                styles={{ content: { fontSize: 16, color: c, whiteSpace: 'nowrap' } }} />
            </Card>
          </Col>
        ))}
      </Row>
      {err && <Card size="small"><Text type="danger">{err}</Text></Card>}
      <Text type="secondary">auto-refresh 5s · <a onClick={refresh}><ReloadOutlined /> refresh</a></Text>
    </Space>
  )
}

function Cluster() {
  const { data, err } = usePoll(() => api('/cluster'), 5000, [])
  const columns = [
    { title: 'ID', dataIndex: 'id', key: 'id' },
    { title: 'Host', key: 'host', render: (_, r) => `${r.host}:${r.port}` },
    { title: 'Controller', key: 'c', render: (_, r) => (r.controller ? <Tag color="gold">controller</Tag> : <Tag>broker</Tag>) },
    {
      title: 'Alive', key: 'a', render: (_, r) => (r.alive
        ? <Tag color="green">alive</Tag> : <Tag color="red">down</Tag>),
    },
  ]
  return (
    <Space orientation="vertical" style={{ width: '100%' }}>
      <Title level={5}>Controller: {data?.controller ?? (err || '…')}</Title>
      <Table scroll={{ x: 'max-content' }} rowKey="id" size="small" loading={!data && !err} columns={columns}
        dataSource={data?.brokers || []} pagination={false} />
    </Space>
  )
}

function Topics() {
  const { data, err, refresh } = usePoll(() => api('/topics'), 0, [])
  const [msg, ctx] = message.useMessage()
  const del = async (name) => {
    try {
      await api(`/topics/${name}`, { method: 'DELETE' })
      msg.success(`topic ${name} deleted`)
      refresh()
    } catch (e) { msg.error(String(e.message || e)) }
  }
  const columns = [
    {
      title: 'Topic', dataIndex: 'name', key: 'n', render: (n, r) => (
        <Space>{n}{r.internal && <Tag color="purple">internal</Tag>}</Space>
      ),
    },
    { title: 'Partitions', key: 'p', render: (_, r) => r.partitions.length },
    { title: 'URP', dataIndex: 'underReplicated', key: 'u', render: (v) => (v > 0 ? <Tag color="orange">{v}</Tag> : 0) },
    { title: 'Leaderless', dataIndex: 'leaderless', key: 'l', render: (v) => (v > 0 ? <Tag color="red">{v}</Tag> : 0) },
    {
      title: '', key: 'op', width: 90, render: (_, r) => r.internal ? null : (
        <Popconfirm title={`Delete topic ${r.name}?`} okType="danger" onConfirm={() => del(r.name)}>
          <Button danger size="small">Delete</Button>
        </Popconfirm>
      ),
    },
  ]
  const expanded = (rec) => (
    <Table scroll={{ x: 'max-content' }} rowKey="partition" size="small" pagination={false}
      columns={[
        { title: 'Partition', dataIndex: 'partition', key: 'p' },
        { title: 'Leader', dataIndex: 'leader', key: 'l' },
        { title: 'Epoch', dataIndex: 'leaderEpoch', key: 'e' },
        { title: 'ISR', dataIndex: 'isr', key: 'i' },
        { title: 'Replicas', dataIndex: 'replicas', key: 'r' },
        {
          title: 'State', key: 's', render: (_, p) => (p.state === 'ok'
            ? <Tag color="green">ok</Tag> : <Tag color="orange">{p.state}</Tag>),
        },
      ]}
      dataSource={rec.partitions} />
  )
  return (
    <Space orientation="vertical" style={{ width: '100%' }}>
      {ctx}
      {err && <Text type="danger">{err}</Text>}
      <Table scroll={{ x: 'max-content' }} rowKey="name" size="small" loading={!data && !err} columns={columns}
        dataSource={data || []} pagination={false} expandable={{ expandedRowRender: expanded }} />
    </Space>
  )
}

function Groups() {
  const { data, err, refresh } = usePoll(() => api('/groups'), 0, [])
  const [sel, setSel] = useState(null)
  const { data: off } = usePoll(
    () => (sel ? api(`/groups/${sel}/offsets`) : Promise.resolve(null)), 0, [sel],
  )
  const columns = [
    { title: 'Group', dataIndex: 'group', key: 'g' },
    { title: 'State', dataIndex: 'state', key: 's', render: (s) => <Tag>{s}</Tag> },
    { title: 'Members', dataIndex: 'members', key: 'm' },
    {
      title: '', key: 'op', width: 110, render: (_, r) => (
        <Button size="small" onClick={() => setSel(r.group)}>Offsets</Button>
      ),
    },
  ]
  return (
    <Space orientation="vertical" style={{ width: '100%' }}>
      {err && <Text type="danger">{err}</Text>}
      <Table scroll={{ x: 'max-content' }} rowKey="group" size="small" loading={!data && !err} columns={columns}
        dataSource={data || []} pagination={false} />
      {sel && (
        <Card size="small" title={`Offsets · ${sel}`}>
          <Table scroll={{ x: 'max-content' }} rowKey={(r) => `${r.topic}-${r.partition}`} size="small" pagination={false}
            dataSource={off || []}
            columns={[
              { title: 'Topic', dataIndex: 'topic', key: 't' },
              { title: 'Partition', dataIndex: 'partition', key: 'p' },
              { title: 'Commit', key: 'c', render: (_, r) => (
                <Tooltip title={r.offset}><code>{String(r.offset).slice(0, 40)}</code></Tooltip>
              ) },
              {
                title: '', key: 'r', render: (_, r) => (
                  <Popconfirm title={`Reset ${r.topic}-${r.partition} to earliest?`}
                    okType="danger" onConfirm={async () => {
                      await api(`/groups/${sel}/offsets`, {
                        method: 'POST',
                        body: JSON.stringify({ topic: r.topic, partitions: [r.partition], to: 'earliest' }),
                      })
                      message.success('offset reset')
                    }}>
                    <Button danger size="small">Reset</Button>
                  </Popconfirm>
                ),
              },
            ]} />
        </Card>
      )}
    </Space>
  )
}

function Audit() {
  const { data, err } = usePoll(() => api('/audit?limit=100'), 0, [])
  return (
    <Table scroll={{ x: 'max-content' }} rowKey={(r, i) => i} size="small" loading={!data && !err}
      dataSource={data || []} pagination={{ pageSize: 15 }}
      columns={[
        { title: 'Time', dataIndex: 'ts', key: 't', render: (t) => new Date(t).toLocaleString() },
        { title: 'Action', dataIndex: 'action', key: 'a', render: (a) => <Tag color="blue">{a}</Tag> },
        { title: 'Target', dataIndex: 'target', key: 'g' },
        { title: 'Detail', dataIndex: 'detail', key: 'd', ellipsis: true },
      ]} />
  )
}

const items = [
  { key: 'overview', icon: <ApiOutlined />, label: 'Overview' },
  { key: 'cluster', icon: <AlertOutlined />, label: 'Brokers' },
  { key: 'topics', icon: <DatabaseOutlined />, label: 'Topics' },
  { key: 'groups', icon: <TeamOutlined />, label: 'Groups' },
  { key: 'audit', icon: <FileSearchOutlined />, label: 'Audit' },
]

function App() {
  const [page, setPage] = useState('overview')
  return (
    <Layout style={{ minHeight: '100vh' }}>
      <Sider width={200} theme="dark">
        <div style={{
          height: 32, margin: 16, color: 'rgba(255,255,255,.85)',
          fontSize: 16, fontWeight: 600, textAlign: 'center',
        }}>
          Kafka Console
        </div>
        <Menu mode="inline" theme="dark" selectedKeys={[page]} items={items}
          onClick={(e) => setPage(e.key)} defaultOpenKeys={['overview']} />
      </Sider>
      <Layout>
        <Header style={{ padding: '0 24px', background: '#fff' }}>
          <Text strong style={{ fontSize: 16 }}>
            {items.find((i) => i.key === page)?.label}
          </Text>
        </Header>
        <Content style={{ margin: '24px 16px', padding: 24, minHeight: 280, background: '#fff' }}>
          {page === 'overview' && <Overview />}
          {page === 'cluster' && <Cluster />}
          {page === 'topics' && <Topics />}
          {page === 'groups' && <Groups />}
          {page === 'audit' && <Audit />}
        </Content>
        <Footer style={{ textAlign: 'center' }}>xkafka console &copy;2026</Footer>
      </Layout>
    </Layout>
  )
}

createRoot(document.getElementById('root')).render(
  <StrictMode>
    <ErrorBoundary><App /></ErrorBoundary>
  </StrictMode>,
)
