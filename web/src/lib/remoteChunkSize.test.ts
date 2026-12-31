import { describe, it, expect } from 'vitest'
import {
  MAX_S3_CHUNK_SIZE_MI,
  MIN_S3_CHUNK_SIZE_MI,
  S3_CHUNK_SIZE_ERROR,
  chunkSizeDraftFromParam,
  formatS3ChunkSizeMi,
  parseS3ChunkSize,
  validateS3ChunkSize,
} from './remoteChunkSize'

describe('remoteChunkSize', () => {
  it('parses plain Mi input and rclone spellings within the S3 multipart bounds', () => {
    expect(parseS3ChunkSize('64')).toEqual({ ok: true, value: 64 })
    expect(parseS3ChunkSize(' 200 ')).toEqual({ ok: true, value: 200 })
    expect(parseS3ChunkSize('64Mi')).toEqual({ ok: true, value: 64 })
    expect(parseS3ChunkSize('64M')).toEqual({ ok: true, value: 64 })
    expect(parseS3ChunkSize('64MiB')).toEqual({ ok: true, value: 64 })
    expect(parseS3ChunkSize('64mi')).toEqual({ ok: true, value: 64 })
    expect(parseS3ChunkSize('5')).toEqual({ ok: true, value: MIN_S3_CHUNK_SIZE_MI })
    expect(parseS3ChunkSize(String(MAX_S3_CHUNK_SIZE_MI))).toEqual({ ok: true, value: MAX_S3_CHUNK_SIZE_MI })
  })

  it('rejects out-of-range, fractional, wrong-unit and non-numeric values', () => {
    for (const raw of [
      '0', '4', '4Mi', '5121', '5121Mi', '-1', '-1Mi',
      '64Gi', '64Ki', '64.5Mi', '12.5', 'abc', '', '   ', '64MiB extra',
    ]) {
      expect(parseS3ChunkSize(raw), raw).toEqual({ ok: false, error: S3_CHUNK_SIZE_ERROR })
    }
  })

  it('formats canonical params values', () => {
    expect(formatS3ChunkSizeMi(200)).toBe('200Mi')
    expect(formatS3ChunkSizeMi(5)).toBe('5Mi')
    expect(formatS3ChunkSizeMi(5120)).toBe('5120Mi')
  })

  it('maps params values to the Mi input text and keeps invalid text visible', () => {
    expect(chunkSizeDraftFromParam('200Mi')).toBe('200')
    expect(chunkSizeDraftFromParam('200M')).toBe('200')
    expect(chunkSizeDraftFromParam('64')).toBe('64')
    expect(chunkSizeDraftFromParam('12.5')).toBe('12.5')
    expect(chunkSizeDraftFromParam('abc')).toBe('abc')
    expect(chunkSizeDraftFromParam('')).toBe('')
  })

  it('validates stored params values for inline feedback', () => {
    expect(validateS3ChunkSize('64Mi')).toBe('')
    expect(validateS3ChunkSize('200M')).toBe('')
    expect(validateS3ChunkSize('4Mi')).toBe(S3_CHUNK_SIZE_ERROR)
    expect(validateS3ChunkSize('4')).toBe(S3_CHUNK_SIZE_ERROR)
    expect(validateS3ChunkSize('')).toBe(S3_CHUNK_SIZE_ERROR)
  })
})