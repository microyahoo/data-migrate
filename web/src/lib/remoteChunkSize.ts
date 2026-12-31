/**
 * S3 chunk_size helpers shared by the remote form and its tests.
 *
 * The server validates the same bounds in internal/rclonemodel/remote_params.go:
 * rclone's S3 backend requires multipart parts of at least 5 MiB and S3 allows at
 * most 5 GiB per part. The console edits the value as a whole number of Mi and
 * always submits the canonical "<N>Mi" spelling.
 */
export const S3_CHUNK_SIZE_KEY = 'chunk_size'
export const MIN_S3_CHUNK_SIZE_MI = 5
export const MAX_S3_CHUNK_SIZE_MI = 5120
export const S3_CHUNK_SIZE_ERROR =
  `chunk_size 必须是 ${MIN_S3_CHUNK_SIZE_MI} 到 ${MAX_S3_CHUNK_SIZE_MI} 之间的整数 Mi（例如 64Mi、200Mi）`

export type S3ChunkSizeParseResult = { ok: true; value: number } | { ok: false; error: string }

const S3_CHUNK_SIZE_VALUE_PATTERN = /^([0-9]+)(?:m|mi|mib)$/i
const INTEGERS_ONLY = /^[0-9]+$/

function inRange(mi: number): boolean {
  return Number.isSafeInteger(mi) && mi >= MIN_S3_CHUNK_SIZE_MI && mi <= MAX_S3_CHUNK_SIZE_MI
}

/**
 * Parse a plain integer Mi input ("200") or a full rclone chunk_size value
 * ("200Mi" / "200M" / "200MiB", any case). Anything else is rejected.
 */
export function parseS3ChunkSize(raw: string): S3ChunkSizeParseResult {
  const trimmed = (raw || '').trim()
  if (INTEGERS_ONLY.test(trimmed)) {
    const value = Number(trimmed)
    return inRange(value) ? { ok: true, value } : { ok: false, error: S3_CHUNK_SIZE_ERROR }
  }
  const match = S3_CHUNK_SIZE_VALUE_PATTERN.exec(trimmed)
  if (!match) return { ok: false, error: S3_CHUNK_SIZE_ERROR }
  const value = Number(match[1])
  return inRange(value) ? { ok: true, value } : { ok: false, error: S3_CHUNK_SIZE_ERROR }
}

/** Canonical value written into params and sent to the server. */
export function formatS3ChunkSizeMi(mi: number): string {
  return `${mi}Mi`
}

/**
 * Build the Mi input text from a params value. Valid values (whatever their
 * rclone spelling, or a plain number already in the field) become the plain
 * integer shown next to the "Mi" suffix; invalid text stays visible so the
 * operator can correct it instead of having the field silently cleared.
 */
export function chunkSizeDraftFromParam(raw: string): string {
  const trimmed = (raw || '').trim()
  if (!trimmed) return ''
  const parsed = parseS3ChunkSize(trimmed)
  return parsed.ok ? String(parsed.value) : trimmed
}

/** Error message for inline feedback, or '' when the value is acceptable. */
export function validateS3ChunkSize(raw: string): string {
  const parsed = parseS3ChunkSize(raw)
  return parsed.ok ? '' : parsed.error
}
