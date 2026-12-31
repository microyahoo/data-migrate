// Mirrors internal/errtext: the Agent's fallback summary carries no cause.
export const GENERIC_WORKER_MESSAGE = '工作节点操作失败。'

function text(value: unknown): string {
  return typeof value === 'string' ? value.trim() : ''
}

export function isGenericErrorMessage(message: unknown): boolean {
  return text(message) === GENERIC_WORKER_MESSAGE
}

// Joins the friendly summary with the raw technical error so the real cause is
// always visible, whether or not the Agent recognized the error.
export function composeErrorText(user: unknown, technical: unknown): string {
  const u = text(user)
  const t = text(technical)
  if (!t || u.includes(t)) return u
  if (!u || u === GENERIC_WORKER_MESSAGE) return t
  return `${u}: ${t}`
}
