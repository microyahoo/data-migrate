export class ApiError extends Error {
  code?: string
  status: number
  retryAfterMs?: number

  constructor(message: string, status: number, code?: string) {
    super(message)
    this.name = 'ApiError'
    this.status = status
    this.code = code
  }
}

async function req<T = unknown>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, {
    credentials: 'same-origin',
    cache: 'no-store',
    ...init,
    headers: init?.body instanceof FormData
      ? init.headers
      : { 'Content-Type': 'application/json', ...(init?.headers ?? {}) },
  })

  if (res.status === 401) {
    // /login is handled by the server and redirects to IAM. Do not write a
    // hash here: HashRouter has no login route, so /#login renders the 404
    // placeholder instead of starting the login flow.
    window.location.replace('/login')
    throw new ApiError('登录已过期', 401)
  }

  if (res.status === 403) {
    throw new ApiError('没有权限执行此操作', 403)
  }

  if (!res.ok) {
    const data = await res.json().catch(() => ({}))
    const error = new ApiError(data.error || `HTTP ${res.status}`, res.status, data.code)
    const wait = res.status === 429 && res.headers.get('Retry-After')
    if (wait) {
      const serverDate = Date.parse(res.headers.get('Date') || '')
      const milliseconds = /^\d+$/.test(wait) ? Number(wait) * 1000 : Date.parse(wait) - (Number.isFinite(serverDate) ? serverDate : Date.now())
      if (Number.isFinite(milliseconds)) error.retryAfterMs = Math.max(0, milliseconds)
    }
    throw error
  }

  if (res.status === 204) return undefined as T
  return (await res.json()) as T
}

export function getJSON<T = unknown>(path: string, signal?: AbortSignal) {
  return req<T>(path, signal ? { signal } : undefined)
}

export function postJSON<T = unknown, B = unknown>(path: string, body?: B) {
  return req<T>(path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  })
}

export function putJSON<T = unknown, B = unknown>(path: string, body?: B) {
  return req<T>(path, {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  })
}

export function patchJSON<T = unknown, B = unknown>(path: string, body?: B) {
  return req<T>(path, {
    method: 'PATCH',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  })
}

export function del<T = unknown>(path: string) {
  return req<T>(path, { method: 'DELETE' })
}
