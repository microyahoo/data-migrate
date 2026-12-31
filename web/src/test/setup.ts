import '@testing-library/jest-dom/vitest'
import { vi, afterEach } from 'vitest'
import { cleanup } from '@testing-library/react'

afterEach(() => {
  cleanup()
  vi.clearAllMocks()
  // Pages persist view state (task filters, for one) in sessionStorage so it
  // survives a trip into a detail page. jsdom keeps one store per file, so
  // without this a value written by one test leaks into the next.
  sessionStorage.clear()
})
