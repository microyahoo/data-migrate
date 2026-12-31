import { getJSON } from './client'

export interface MonitoringDashboard {
  id: 'business' | 'server' | 'workers'
  title: string
  embed_url: string
  external_url: string
}

export interface MonitoringConfig {
  process_mode?: boolean
  task_enabled?: boolean
  enabled: boolean
  environment: string
  worker_panels?: WorkerPanel[]
  server_panels?: ServerPanel[]
  dashboards: MonitoringDashboard[]
}

export const monitoringQuery = {
  queryKey: ['admin', 'monitoring'],
  queryFn: () => getJSON<MonitoringConfig>('/api/admin/monitoring'),
  staleTime: Infinity,
}

export interface WorkerPanel {
  group_id: string
  id: string
  group: string
  title: string
  unit: string
  network?: boolean
}
export interface HistorySeries {
  name: string
  interface?: string
  values: (number | null)[]
}
export interface MetricHistory {
  error_routes?: Record<number, { total: number; items: { route: string; count: number }[] }>
  peak?: number
  peak_time?: number
  last_sample: number | null
  start: number
  end: number
  step: number
  points: number
  series: HistorySeries[]
}
export function sampledSeries(history?: MetricHistory) {
  return history?.series.filter(line => line.values.some(value => value !== null)) ?? []
}

export function workerHistoryWindow(range: string, signal: AbortSignal) {
  return getJSON<{ from: number; to: number }>(
    `/api/admin/monitoring/window?${new URLSearchParams({ range })}`, signal,
  )
}

export function workerHistory(id: string, panel: string, from: number, to: number, nic: string, signal: AbortSignal) {
  const query = new URLSearchParams({panel, from: String(from), to: String(to)})
  if (nic) query.set('nic', nic)
  return getJSON<MetricHistory>(`/api/admin/monitoring/workers/${encodeURIComponent(id)}/history?${query}`, signal)
}

export function workerInterfaces(id: string, from: number, to: number, signal: AbortSignal) {
  const query = new URLSearchParams({ from: String(from), to: String(to) })
  return getJSON<{ interfaces: string[]; truncated: boolean }>(
    `/api/admin/monitoring/workers/${encodeURIComponent(id)}/interfaces?${query}`, signal,
  )
}

export type ServerDimension = 'route' | 'request_kind' | 'method' | 'operation'
export interface ServerPanel extends Omit<WorkerPanel, 'network'> {
  filters?: ServerDimension[]
}
export interface ServiceAvailability {
  evaluated_at: number
  primary_expires_at?: number
  primary?: string
  values: Record<string, number | undefined>
}
export type HTTPStats = Partial<Record<'count'|'qps'|'error_percent'|'errors'|'p95'|'samples'|'expected_samples'|'covered_seconds', number>>
export type RouteField = 'qps' | 'p95' | 'errors'
export interface RoutePage {
  total: number
  partial: boolean
  items: ({ route: string; covered_seconds: number } & Record<RouteField, number | null>)[]
}
export function serverMetrics<T>(view: 'availability'|'http'|'history'|'routes'|'options', params: URLSearchParams, signal: AbortSignal) {
  return getJSON<T>(`/api/admin/monitoring/server/${view}?${params}`, signal)
}

export function taskMonitorData<T>(task: string, params: URLSearchParams, signal: AbortSignal) {
  return getJSON<T>(`/api/tasks/${encodeURIComponent(task)}/monitoring?${params}`, signal)
}
