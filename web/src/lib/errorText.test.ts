import { describe, it, expect } from 'vitest'
import { GENERIC_WORKER_MESSAGE, composeErrorText, isGenericErrorMessage } from './errorText'

describe('composeErrorText', () => {
  it('replaces the generic summary with the raw cause', () => {
    expect(composeErrorText(GENERIC_WORKER_MESSAGE, 'lstat /a: not a directory')).toBe('lstat /a: not a directory')
  })

  it('keeps a specific summary and appends the raw cause', () => {
    expect(composeErrorText('Destination storage is read-only.', 'read-only file system'))
      .toBe('Destination storage is read-only.: read-only file system')
  })

  it('handles missing or duplicate parts', () => {
    expect(composeErrorText('worker disk full', undefined)).toBe('worker disk full')
    expect(composeErrorText('', 'connection reset')).toBe('connection reset')
    expect(composeErrorText('connection reset', 'connection reset')).toBe('connection reset')
    expect(composeErrorText(undefined, undefined)).toBe('')
  })
})

describe('isGenericErrorMessage', () => {
  it('matches only the Agent fallback text', () => {
    expect(isGenericErrorMessage(` ${GENERIC_WORKER_MESSAGE} `)).toBe(true)
    expect(isGenericErrorMessage('Destination storage is read-only.')).toBe(false)
  })
})
