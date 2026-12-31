import { describe, expect, it, vi } from 'vitest'
import { listAllRemotes } from './remotes'

const getJSON = vi.hoisted(() => vi.fn())

vi.mock('./client', () => ({ getJSON }))

describe('listAllRemotes', () => {
  it('loads and combines every remote page', async () => {
    getJSON.mockImplementation((path: string) => {
      const page = Number(new URL(`http://dataflux${path}`).searchParams.get('page'))
      return Promise.resolve({
        items: [{ id: `remote-${page}` }],
        total: 201,
        page,
        size: 100,
      })
    })

    await expect(listAllRemotes()).resolves.toEqual([
      { id: 'remote-1' },
      { id: 'remote-2' },
      { id: 'remote-3' },
    ])
    expect(getJSON).toHaveBeenCalledTimes(3)
    expect(getJSON).toHaveBeenNthCalledWith(1, '/api/remotes?page=1&size=100')
    expect(getJSON).toHaveBeenNthCalledWith(2, '/api/remotes?page=2&size=100')
    expect(getJSON).toHaveBeenNthCalledWith(3, '/api/remotes?page=3&size=100')
  })
})
