import { ApiError, getJSON } from './client'
import type { FsListDirsResponse, FsListFilesResponse } from './types'

export function listFiles(
  fs: string,
  remote: string,
  region: string,
  search = '',
) {
  const query = new URLSearchParams({ fs, remote, region })
  if (search) query.set('search', search)
  return getJSON<FsListFilesResponse>(`/api/fs/list-files?${query.toString()}`)
}

export function listDirs(fs: string, remote: string, region: string) {
  const query = new URLSearchParams({ fs, remote, region })
  return getJSON<FsListDirsResponse>(`/api/fs/list-dirs?${query.toString()}`)
}

/** Path existence check result. */
export interface PathCheckResult {
  exists: boolean
  type: 'file' | 'directory' | 'unknown'
  /**
   * True when the probe itself failed (timeout, network, worker unavailable),
   * so `exists: false` is not a confirmation that the path is absent. Callers
   * must render this as "unknown", never as "does not exist".
   */
  inconclusive?: boolean
  /**
   * Server-provided message for a probe rejection worth showing verbatim:
   * 4xx validation/ACL failures, and 503 when the Worker's Agent predates
   * the transient stat capability or the region has no schedulable Worker.
   */
  errorMessage?: string
}

/**
 * Check whether a remote path exists and whether it is a file or directory.
 *
 * Uses /api/fs/stat. The server answers worker-local paths (a local remote, or
 * a same-region filesystem remote with SFTP enabled) with a POSIX stat on the
 * Worker, so a missing path costs one syscall instead of a parent-directory
 * enumeration. Everything else — S3, a cross-region SFTP remote — still goes
 * through rclone's operations/stat, which tries the sub-path form first (cheap
 * when the parent is small) and falls back to statting the whole path as its
 * own fs root (cheap when the target is small); bucket backends use their
 * prefix listing.
 *
 * A probe that times out or fails is reported separately from "does not
 * exist": the server only answers exists=false when the path is definitively
 * absent, and a permission error is "unknown", never "missing".
 *
 * A non-2xx response is thrown as ApiError. Callers render a 4xx rejection and
 * a 503 (Agent lacks transient stat support, or no Worker is schedulable) with
 * the server's message; 502/504 mean the probe was inconclusive.
 */
export async function checkPath(
  fs: string,
  remote: string,
  region: string,
  signal?: AbortSignal,
): Promise<PathCheckResult> {
  const params = new URLSearchParams({ fs, remote, region })
  const response = await fetch(`/api/fs/stat?${params}`, { signal })
  if (!response.ok) {
    const text = await response.text()
    throw new ApiError(errorTextFromBody(text), response.status)
  }
  const result: { exists: boolean; is_dir?: boolean } = await response.json()
  if (!result.exists) {
    return { exists: false, type: 'unknown' }
  }
  return { exists: true, type: result.is_dir ? 'directory' : 'file' }
}

// errorTextFromBody prefers the human-readable field of a Huma/JSON error body
// so the picker can show "path is outside the mount points" rather than raw
// JSON.
function errorTextFromBody(text: string): string {
  const trimmed = text.trim()
  if (trimmed.startsWith('{')) {
    try {
      const body = JSON.parse(trimmed) as { detail?: unknown; error?: unknown; title?: unknown }
      for (const key of ['detail', 'error', 'title'] as const) {
        const value = body[key]
        if (typeof value === 'string' && value) return value
      }
    } catch {
      // Not JSON; fall through to the raw text.
    }
  }
  return trimmed || 'request failed'
}
