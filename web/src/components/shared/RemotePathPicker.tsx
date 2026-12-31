import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import type { RegionItem, Remote } from '@/api/types'
import { checkPath, type PathCheckResult } from '@/api/fs'
import { ApiError } from '@/api/client'
import { FileBrowser, type FileBrowserKind } from './FileBrowser'

function normalizeMount(mount: string) {
  return mount.replace(/\/+$/, '')
}

function normalizeSub(sub: string) {
  return sub.trim().replace(/^\/+/, '')
}

// parentPath drops the last segment of a remote sub-path. A trailing slash
// already marks a directory, so it is normalized away first. "/a.pkl" becomes
// "/", "a/b.pkl" becomes "a", and a bare "a.pkl" becomes the remote root.
function parentPath(sub: string) {
  const trimmed = sub.trim().replace(/\/+$/, '')
  const slash = trimmed.lastIndexOf('/')
  if (slash < 0) return ''
  return slash === 0 ? '/' : trimmed.slice(0, slash)
}

/** 远端是否配置了路径别名（两字段同现且不同）。 */
// 路径别名配置存放在远端 params 的 dm_ 键中（与 dm_region 同一约定）。
export const PATH_DISPLAY_PARAM = 'dm_path_display'
export const PATH_ACTUAL_PARAM = 'dm_path_actual'

export function remotePathAlias(remote?: Remote): { alias: string; prefix: string } {
  const params = remote?.params || {}
  return {
    alias: (params[PATH_DISPLAY_PARAM] || '').trim(),
    prefix: (params[PATH_ACTUAL_PARAM] || '').trim(),
  }
}

export function remoteHasPathAlias(remote?: Remote): boolean {
  const { alias, prefix } = remotePathAlias(remote)
  return !!alias && !!prefix && alias !== prefix
}

/** 把远端元数据里的真实挂载点/路径换成 display 形态展示。展示层拼接保证单个 "/"：
 *  display 与 actual 前缀都先去尾 "/"，再以 tail 拼接，所得到的 display 形态经
 *  服务端入口替换（dm_path_display -> dm_path_actual）能还原回原真实路径。
 *  未配置别名、或不在 actual 前缀下时原样返回。 */
function pathToAliasForm(remote: Remote | undefined, real: string): string {
  if (!remoteHasPathAlias(remote)) return real
  const { alias: aliasRaw, prefix: prefixRaw } = remotePathAlias(remote)
  if (normalizeMount(real) === normalizeMount(prefixRaw)) return aliasRaw
  if (real.startsWith(prefixRaw)) return aliasRaw + real.slice(prefixRaw.length)
  return real
}

function buildFs(remoteName: string, flags: { absolutePaths: boolean; aliasRemote: boolean; preserveAbsolute: boolean }, mount: string, sub: string, remote: Remote | undefined) {
  if (!remoteName) return ''
  if (mount) {
    // 挂载点以 display 形态提交：`remote:<display挂载点>/子路径`，服务端入口替换
    // 还原回真实挂载路径（配置校验保证每个挂载点都在规范化 dm_path_actual 下）。
    const displayM = flags.aliasRemote ? pathToAliasForm(remote, mount) : mount
    const m = normalizeMount(displayM)
    const s = normalizeSub(sub)
    return s ? `${remoteName}:${m}/${s}` : `${remoteName}:${m}`
  }
  const s = flags.preserveAbsolute || flags.absolutePaths ? sub.trim() : normalizeSub(sub)
  return s ? `${remoteName}:${s}` : `${remoteName}:`
}

/** 计算远端选择器的路径形态标志：
 *  - absolutePaths：无挂载点的 local/sftp 远端保持绝对路径；
 *  - aliasRemote：远端配置了 dm_path_display（提交/展示用 display 形态）；
 *  - preserveAbsolute：启用别名的远端下用户输入是 display 形态绝对路径，前导 "/" 属于
 *    路径前缀本身，不得像普通相对子路径那样剥除。 */
function pickerPathFlags(remote: Remote | undefined, mount: string, sub: string) {
  const type = remote?.type
  const absolutePaths = !mount && (type === 'sftp' || type === 'local')
  const aliasRemote = remoteHasPathAlias(remote)
  const preserveAbsolute = aliasRemote && !mount && (sub.startsWith('/') || sub === '')
  return { absolutePaths, aliasRemote, preserveAbsolute }
}

function parseFs(value: string) {
  const idx = value.indexOf(':')
  if (idx <= 0) return { remoteName: value, path: '' }
  return { remoteName: value.slice(0, idx), path: value.slice(idx + 1) }
}

export interface RemotePathPickerProps {
  label: string
  value: string
  onChange: (value: string) => void
  onPathInfo?: (info: PathCheckResult | null) => void
  /** Called with the resolved fs string just before path-check is triggered.
   *  Return a new fs string to replace it (e.g. strip a trailing filename),
   *  or return the original unchanged. When the value changes, onChange is
   *  also called so the parent state stays in sync. */
  transformPathBeforeCheck?: (fsStr: string) => string
  remotes: Remote[]
  regions: RegionItem[]
  typeFilter?: string | null
  required?: boolean
  hint?: string
  /** What the browse dialog offers: a directory, a file, or either one. Use
   *  'both' where a single file is a valid value, e.g. the sync source. */
  browserKind?: FileBrowserKind
}

// Collapse duplicate probes. The create page mounts three pickers, and focus
// moving between fields fires blur repeatedly; without a short debounce the same
// path can be probed several times before the previous answer arrives.
const PATH_PROBE_DEBOUNCE_MS = 200

export function RemotePathPicker({ label, value, onChange, onPathInfo, transformPathBeforeCheck, remotes, regions, typeFilter = null, required, hint, browserKind = 'directory' }: RemotePathPickerProps) {
  const [region, setRegion] = useState('')
  const [remoteName, setRemoteName] = useState('')
  const [mount, setMount] = useState('')
  const [sub, setSub] = useState('')
  const [browserOpen, setBrowserOpen] = useState(false)
  const [pathCheck, setPathCheck] = useState<{ status: 'idle' | 'loading' | 'done'; result: PathCheckResult | null }>({ status: 'idle', result: null })
  const checkSeq = useRef(0)
  const probeTimer = useRef<ReturnType<typeof setTimeout> | null>(null)
  // In-flight probes by fs+region so a repeated blur joins the running request.
  const inFlightProbes = useRef(new Map<string, { promise: Promise<PathCheckResult>; controller: AbortController }>())

  const remote = useMemo(() => remotes.find((r) => r.name === remoteName), [remotes, remoteName])
  const mounts = useMemo(() => {
    const values = (remote?.mount_points || []).filter(Boolean).map(normalizeMount)
    return [...new Set(values)]
  }, [remote])
  // For sftp/local remotes without mount_points, the Params["root"] is the
  // implicit base path. Expose it as a read-only prefix so the user knows
  // which directory their sub-path is relative to.
  const implicitRoot = useMemo(() => {
    if (!remote || mounts.length > 0) return ''
    if (remote.type !== 'sftp' && remote.type !== 'local') return ''
    return normalizeMount(remote.params?.root || '') || ''
  }, [remote, mounts])

  const cancelProbes = useCallback(() => {
    if (probeTimer.current !== null) {
      clearTimeout(probeTimer.current)
      probeTimer.current = null
    }
    for (const probe of inFlightProbes.current.values()) probe.controller.abort()
    inFlightProbes.current.clear()
    checkSeq.current++
  }, [])

  // Unmount cancels the pending debounce and aborts the running request. The
  // server may still let an already-started probe finish: fsStatCache shares it
  // with any coalesced waiter, and one closed tab must not fail the others
  // (context.WithoutCancel). This request itself stops waiting immediately.
  useEffect(() => cancelProbes, [cancelProbes])

  const resetPathCheck = useCallback(() => {
    cancelProbes()
    setPathCheck({ status: 'idle', result: null })
    onPathInfo?.(null)
  }, [cancelProbes, onPathInfo])

  const runPathCheck = useCallback(async (fsStr: string, regionStr: string) => {
    const { remoteName: rn } = parseFs(fsStr)
    if (!rn || !regionStr) {
      resetPathCheck()
      return
    }
    const seq = ++checkSeq.current
    setPathCheck({ status: 'loading', result: null })
    // Join an identical probe that is already running instead of issuing a
    // second one; a different target supersedes it so a slow stat cannot keep
    // probing a path the user has left.
    const key = `${fsStr}\x00${regionStr}`
    let probe = inFlightProbes.current.get(key)
    if (!probe) {
      for (const [otherKey, other] of inFlightProbes.current) {
        if (otherKey === key) continue
        other.controller.abort()
        inFlightProbes.current.delete(otherKey)
      }
      const controller = new AbortController()
      const promise = checkPath(fsStr, '', regionStr, controller.signal).finally(() => {
        if (inFlightProbes.current.get(key)?.controller === controller) inFlightProbes.current.delete(key)
      })
      probe = { promise, controller }
      inFlightProbes.current.set(key, probe)
    }
    try {
      // Pass the full fs string with an empty sub-path rather than splitting
      // into remote-name + absolute-path: for a mount-point-less local/sftp
      // remote with no configured root, the server has no base to join an
      // absolute sub-path under, which doubles up the leading "/" and makes
      // rclone report "directory not found" for a path that actually exists.
      const result = await probe.promise
      if (seq !== checkSeq.current) return // stale
      setPathCheck({ status: 'done', result })
      onPathInfo?.(result)
    } catch (error) {
      if (seq !== checkSeq.current) return
      // The probe failed (usually a 5s timeout on a huge directory); do not
      // turn that into "path does not exist". A 4xx is a deliberate rejection
      // (mount escape, ACL), and a 503 means the Worker's Agent cannot serve
      // transient stat probes (needs an upgrade) or no 工作节点 is schedulable
      // in the region. Both carry an actionable message worth showing
      // verbatim; 502/504 remain an inconclusive "无法确认".
      const message =
        error instanceof ApiError && (
          (error.status >= 400 && error.status < 500) || error.status === 503
        )
          ? error.message
          : undefined
      const unknown: PathCheckResult = {
        exists: false,
        type: 'unknown',
        inconclusive: true,
        errorMessage: message,
      }
      setPathCheck({ status: 'done', result: unknown })
      onPathInfo?.(unknown)
    }
  }, [onPathInfo, resetPathCheck])

  useEffect(() => {
    const { remoteName: rname, path } = parseFs(value || '')
    const r = remotes.find((x) => x.name === rname)
    if (!rname || !r) {
      setRemoteName('')
      setMount('')
      setSub('')
      if (value) setRegion('')
      return
    }
    setRemoteName(rname)
    setRegion(String(r.params?.dm_region || ''))
    const rmounts = (r.mount_points || []).filter(Boolean)
    if (rmounts.length) {
      let selected = ''
      let rest = path
      const rawPath = path.replace(/^\/+/, '')
      const candidates: [string, string][] = rmounts.map((m) => [normalizeMount(m), normalizeMount(m)])
      // 启用别名的远端：同一挂载点还有 display 形态；粘贴 `remote:<display>/挂载点/子路径`
      // 时同样能回填充。
      if (remoteHasPathAlias(r)) {
        for (const m of rmounts) {
          candidates.push([normalizeMount(pathToAliasForm(r, m)), normalizeMount(m)])
        }
      }
      for (const [displayM, realM] of candidates) {
        const prefix = displayM.replace(/^\/+/, '')
        if (rawPath === prefix) { selected = realM; rest = ''; break }
        if (prefix && rawPath.startsWith(prefix + '/')) { selected = realM; rest = rawPath.slice(prefix.length + 1); break }
      }
      setMount(selected || '')
      setSub(rest)
    } else {
      setMount('')
      setSub(path)
    }
  }, [value, remotes])

  const remoteOptions = useMemo(() => {
    return remotes
      .filter((r) => String(r.params?.dm_region || '') === region && (!typeFilter || r.type === typeFilter))
      .sort((a, b) => a.name.localeCompare(b.name))
  }, [remotes, region, typeFilter])

  function apply(remoteName: string, mount: string, sub: string, regionValue: string) {
    const r = remotes.find((x) => x.name === remoteName)
    const flags = pickerPathFlags(r, mount, sub)
    const path = flags.preserveAbsolute || flags.absolutePaths ? sub.trim() : normalizeSub(sub)
    setRemoteName(remoteName)
    setMount(normalizeMount(mount))
    setSub(path)
    setRegion(regionValue)
    resetPathCheck()
    onChange(buildFs(remoteName, flags, normalizeMount(mount), path, r))
  }

  function selectRemote(nextName: string) {
    const r = remotes.find((x) => x.name === nextName)
    if (!r) return
    const nextMounts = (r.mount_points || []).filter(Boolean)
    apply(nextName, nextMounts.length === 1 ? nextMounts[0] : '', '', String(r.params?.dm_region || ''))
  }

  function selectRegion(nextRegion: string) {
    setRegion(nextRegion)
    setRemoteName('')
    setMount('')
    setSub('')
    onChange('')
  }

  function selectMount(nextMount: string) {
    apply(remoteName, normalizeMount(nextMount), '', region)
  }

  function updateSub(nextSub: string) {
    // When the user pastes a full path that starts with the current mount
    // point prefix (e.g. "/mnt/sharedfs02/data/foo" while mount is "/mnt/sharedfs02"),
    // strip the prefix so only the relative part remains in the input.
    // 启用别名的远端同时识别 display 与 actual 两种挂载点前缀。
    if (mount) {
      const mountClean = normalizeMount(mount).replace(/^\/+/, '')
      const inputClean = nextSub.replace(/^\/+/, '')
      const strips: string[] = [mountClean]
      if (remoteHasPathAlias(remote)) {
        const aliasMount = normalizeMount(pathToAliasForm(remote, mount)).replace(/^\/+/, '')
        if (aliasMount && !strips.includes(aliasMount)) strips.push(aliasMount)
      }
      for (const prefix of strips) {
        if (prefix && inputClean.startsWith(prefix + '/')) {
          nextSub = inputClean.slice(prefix.length + 1)
          break
        }
        if (prefix && inputClean === prefix) {
          nextSub = ''
          break
        }
      }
    }
    // Also strip the "remoteName:" prefix if the user pasted a full fs string
    // (e.g. "深圳万国:/mnt/sharedfs02/data/foo").
    if (remoteName && nextSub.startsWith(remoteName + ':')) {
      let stripped = nextSub.slice(remoteName.length + 1)
      if (mount) {
        const mountClean = normalizeMount(mount).replace(/^\/+/, '')
        const strippedClean = stripped.replace(/^\/+/, '')
        if (mountClean && strippedClean.startsWith(mountClean + '/')) {
          stripped = strippedClean.slice(mountClean.length + 1)
        } else if (mountClean && strippedClean === mountClean) {
          stripped = ''
        }
      }
      nextSub = stripped
    }
    apply(remoteName, mount, nextSub, region)
  }

  // browseRootSub is the sub-path the browser starts at. A known file cannot
  // be listed as a directory: rclone resolves the path to the object (and on a
  // bucket prefix with a same-named object may also list the prefix's
  // children), so start at the file's parent instead of at the file itself.
  function browseRootSub() {
    if (pathCheck.status === 'done' && pathCheck.result?.type === 'file') return parentPath(sub)
    return sub
  }

  function browserBasePath() {
    if (!remoteName) return ''
    const flags = pickerPathFlags(remote, mount, sub)
    const rootSub = browseRootSub()
    if (mount) {
      // 展示 display 形态的挂载点路径（浏览器对启用别名的远端以别名根为起点）。
      const displayM = flags.aliasRemote ? pathToAliasForm(remote, mount) : mount
      const m = normalizeMount(displayM)
      const s = normalizeSub(rootSub)
      return s ? `${m}/${s}` : m
    }
    if (flags.aliasRemote && rootSub.startsWith('/')) return rootSub.trim()
    // 无挂载点的启用别名远端：浏览器从别名根开始浏览（文档 §8.4）。
    if (flags.aliasRemote) return remotePathAlias(remote).alias
    return remote?.type === 'sftp' || remote?.type === 'local' ? rootSub.trim() : normalizeSub(rootSub)
  }

  function applyBrowserPath(path: string, isDirectory: boolean) {
    if (!remoteName) return
    // On bucket-backed remotes an object and a directory prefix can share the
    // same name. rclone distinguishes them only by the trailing slash, so a
    // directory chosen in the browser must keep that marker through stat and
    // task creation; otherwise the same-named object wins on S3.
    const browserPath = isDirectory && remote?.type === 's3' && path && !path.endsWith('/')
      ? `${path}/`
      : path
    if (mount) {
      // 浏览器返回的 path 与「展示给浏览器的初始路径」同形态：启用别名的远端是
      // display 形态，其余是 actual 形态。剥离当前展示挂载点的前缀，把相对部分
      // 写回输入框。
      const flags = pickerPathFlags(remote, mount, sub)
      const displayM = normalizeMount(flags.aliasRemote ? pathToAliasForm(remote, mount) : mount)
      const clean = browserPath.replace(/^\/+/, '')
      const mountClean = displayM.replace(/^\/+/, '')
      let s = clean
      if (mountClean) {
        if (clean === mountClean) s = ''
        else if (clean.startsWith(mountClean + '/')) s = clean.slice(mountClean.length + 1)
        else if (clean.startsWith(mountClean)) s = clean.slice(mountClean.length).replace(/^\/+/, '')
      }
      apply(remoteName, normalizeMount(mount), s, region)
    } else {
      apply(remoteName, '', browserPath, region)
    }
    setBrowserOpen(false)
    // Browser knows the type directly
    const result: PathCheckResult = { exists: true, type: isDirectory ? 'directory' : 'file' }
    setPathCheck({ status: 'done', result })
    onPathInfo?.(result)
  }

  function handleSubBlur() {
    if (!remoteName || !region) return
    const r = remotes.find((x) => x.name === remoteName)
    const flags = pickerPathFlags(r, mount, sub)
    let fsStr = buildFs(remoteName, flags, normalizeMount(mount), sub, r)
    if (!fsStr || fsStr === `${remoteName}:`) {
      resetPathCheck()
      return
    }
    if (transformPathBeforeCheck) {
      const transformed = transformPathBeforeCheck(fsStr)
      if (transformed !== fsStr) {
        fsStr = transformed
        onChange(fsStr)
      }
    }
    if (probeTimer.current !== null) clearTimeout(probeTimer.current)
    probeTimer.current = setTimeout(() => {
      probeTimer.current = null
      void runPathCheck(fsStr, region)
    }, PATH_PROBE_DEBOUNCE_MS)
  }

  const showSub = !!remoteName && (mounts.length === 0 || !!mount)
  const canBrowse = showSub && !!region
  const subPlaceholder = browserKind === 'file'
    ? '输入文件路径，或点右侧“浏览”选择'
    : browserKind === 'both'
      ? '输入文件或目录路径（留空为根目录），或点右侧“浏览”选择'
      : '输入子目录（可留空），或点右侧“浏览”选择'

  return (
    <div>
      <div className="flex flex-wrap items-center gap-2">
        <label className="text-[14px] font-medium text-text-sub">
          {label}{required ? <span className="text-failed">*</span> : null}
        </label>
        <select value={region} onChange={(e) => selectRegion(e.target.value)} className="min-w-[120px] rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-1.5 text-[14px]">
          <option value="">选择区域…</option>
          {regions.map((r) => <option key={r.id} value={r.code}>{r.name}</option>)}
        </select>
        <select value={remoteName} onChange={(e) => selectRemote(e.target.value)} disabled={!region} className="min-w-[140px] rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-1.5 text-[14px] disabled:bg-surface-sub">
          <option value="">{region ? '选择存储路径…' : '请先选择区域…'}</option>
          {remoteOptions.map((r) => <option key={r.id} value={r.name}>{r.name}</option>)}
        </select>
        {mounts.length > 1 && (
          <select value={mount} onChange={(e) => selectMount(e.target.value)} className="min-w-[180px] rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-1.5 text-[14px]">
            <option value="">选择挂载点…</option>
            {mounts.map((m) => (
              <option key={m} value={m}>{remoteHasPathAlias(remote) ? pathToAliasForm(remote, m) : m}</option>
            ))}
          </select>
        )}
        {mounts.length === 1 && (
          <span className="inline-flex items-center rounded-[var(--radius-control)] border border-border-strong bg-surface-sub px-2 py-1.5 text-[14px] text-text-sub" title={remoteHasPathAlias(remote) ? pathToAliasForm(remote, mounts[0]) : mounts[0]}>{remoteHasPathAlias(remote) ? pathToAliasForm(remote, mounts[0]) : mounts[0]}</span>
        )}
        {mounts.length === 0 && implicitRoot && (
          <span className="inline-flex items-center rounded-[var(--radius-control)] border border-border-strong bg-surface-sub px-2 py-1.5 text-[14px] text-text-sub" title="根路径">{implicitRoot}</span>
        )}
        <div className="flex min-w-[240px] max-w-[560px] flex-1 items-center gap-1.5">
          <input
            value={sub}
            onChange={(e) => updateSub(e.target.value)}
            onBlur={handleSubBlur}
            disabled={!showSub}
            placeholder={showSub ? subPlaceholder : '请先选择远端' + (mounts.length ? '和挂载点' : '')}
            className="w-full flex-1 rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[14px] disabled:cursor-not-allowed disabled:bg-surface-sub"
          />
          <button
            type="button"
            onClick={() => { if (canBrowse) setBrowserOpen(true) }}
            disabled={!canBrowse}
            className="shrink-0 rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-1.5 text-[14px] text-text-sub hover:border-text-hint hover:bg-surface-sub disabled:cursor-not-allowed disabled:bg-surface-sub disabled:text-text-muted"
          >
            浏览
          </button>
          {pathCheck.status === 'loading' && (
            <span className="shrink-0 rounded-[var(--radius-control)] bg-surface-sub px-2 py-0.5 text-[12px] text-text-muted">检测中…</span>
          )}
          {pathCheck.status === 'done' && pathCheck.result?.inconclusive && (
            <span
              className={
                pathCheck.result.errorMessage
                  ? 'max-w-[280px] shrink-0 truncate rounded-[var(--radius-control)] bg-warn-bg px-2 py-0.5 text-[12px] font-medium text-queued'
                  : 'shrink-0 rounded-[var(--radius-control)] bg-surface-sub px-2 py-0.5 text-[12px] font-medium text-text-muted'
              }
              title={
                pathCheck.result.errorMessage ??
                '路径探测超时或失败；请稍后重试或手动确认'
              }
            >
              ⚠ {pathCheck.result.errorMessage ?? '无法确认'}
            </span>
          )}
          {pathCheck.status === 'done' && !pathCheck.result?.inconclusive && pathCheck.result?.exists && (
            <span className={`shrink-0 rounded-[var(--radius-control)] px-2 py-0.5 text-[12px] font-medium ${pathCheck.result.type === 'file' ? 'bg-info-bg text-brand' : 'bg-success-bg text-success'}`}>
              {pathCheck.result.type === 'file' ? '📄 文件' : '📁 目录'}
            </span>
          )}
          {pathCheck.status === 'done' && !pathCheck.result?.inconclusive && !pathCheck.result?.exists && (
            <span className="shrink-0 rounded-[var(--radius-control)] bg-warn-bg px-2 py-0.5 text-[12px] font-medium text-queued">⚠ 路径不存在</span>
          )}
        </div>
      </div>
      {hint && <p className="mt-1 text-[13px] text-text-muted">{hint}</p>}
      {browserOpen && (
        <FileBrowser
          open
          onClose={() => setBrowserOpen(false)}
          title={`浏览${label}`}
          fs={`${remoteName || ''}:`}
          region={region}
          initialPath={browserBasePath()}
          kind={browserKind}
          onSelect={(path, isDirectory) => applyBrowserPath(path, isDirectory)}
        />
      )}
    </div>
  )
}
