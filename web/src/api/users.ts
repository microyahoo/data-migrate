import { getJSON } from './client'

export interface KnownUser {
  username: string
  display_name?: string
}

// listKnownUsers returns the DataFlux login user directory available to the
// remote whitelist picker. q performs a case-insensitive prefix/contains
// filter on username and display name, so the picker can narrow as the admin
// types. Replies with an empty list when the directory is unavailable —
// typing remains possible and the save-time existence warning still applies.
export async function listKnownUsers(q?: string): Promise<KnownUser[]> {
  const data = await getJSON<{ items: KnownUser[] }>(`/api/users?q=${encodeURIComponent(q ?? '')}`)
  return data.items || []
}