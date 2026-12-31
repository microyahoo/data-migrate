import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useEffect, useMemo, useRef, useState, type KeyboardEvent } from 'react'
import { Link, useNavigate, useParams } from 'react-router-dom'
import { listRemotes, createRemote, updateRemote, getRemoteDefaults } from '@/api/remotes'
import type { RemoteDefaultCandidate } from '@/api/types'
import { listRegions } from '@/api/regions'
import { listKnownUsers, type KnownUser } from '@/api/users'
import { toast } from '@/components/shared/Toast'
import { ArrowLeftIcon, WarningIcon } from '@/components/shared/icons'
import {
  S3_CHUNK_SIZE_ERROR,
  S3_CHUNK_SIZE_KEY,
  chunkSizeDraftFromParam,
  formatS3ChunkSizeMi,
  parseS3ChunkSize,
  validateS3ChunkSize,
} from '@/lib/remoteChunkSize'

type Mode = 'create' | 'edit' | 'clone' | 'view'

export function RemoteFormPage({ mode = 'create' }: { mode?: Mode }) {
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const { id } = useParams()
  const regionsQuery = useQuery({ queryKey: ['regions'], queryFn: listRegions })
  const regions = regionsQuery.data?.items ?? []
  // 候选项接口仅管理员可读。非管理员打开详情页会拿到 403，这里不重试也不报错，
  // 只是不渲染默认参数区——他本来也改不了这些参数。远端表单本身仅管理员可进入，
  // 因此 403 只可能来自这一种浏览场景。
  const defaultsQuery = useQuery({
    queryKey: ['remote-defaults'],
    queryFn: getRemoteDefaults,
    retry: false,
    throwOnError: false,
  })
  const defaultTypes = defaultsQuery.data?.types ?? []

  const [name, setName] = useState('')
  const [type, setType] = useState('s3')
  const [region, setRegion] = useState('idc')
  const [params, setParams] = useState<Record<string, string>>({})
  const [mountList, setMountList] = useState<string[]>([''])
  // 认证用户：创建与修改统一与「挂载点」同风格的逐行编辑；每行输入时根据
  // 登录用户目录动态下拉补全，失焦/提交时校验用户是否存在（见 validatedRows）。
  const [allowedUserRows, setAllowedUserRows] = useState<string[]>([''])
  // 路径前缀别名存放在 params 的 dm_ 键中（与 dm_region 同一约定），
  // 两个输入框必须同现或同空（后端校验），留空关闭。
  const [pathAlias, setPathAlias] = useState('')
  const [pathPrefix, setPathPrefix] = useState('')
  // 服务端默认参数的逐项开关。候选来自 [remote_defaults.*]（按生效的 rclone
  // 类型分组，local+sftp 取 sftp），dismissed 记录显式关掉的键：它必须落库，
  // 否则「关掉」与「服务端不再提供该项」在 params 里无法区分。
  const [declinedDefaults, setDeclinedDefaults] = useState<string[]>([])
  // 创建模式下已预置默认值的「生效类型」。用它判断本次是首次预置还是切换类型：
  // 切换时要把上一个类型的键撤掉，否则 env_auth 会被带进 local 远端。
  // 编辑/克隆不预置——那会把默认值硬塞进已有远端。
  const defaultsSeededTypeRef = useRef<string | null>(null)
  // S3 分片大小输入框的草稿（Mi）。合法时同步写入 params.chunk_size 的规范
  // 写法 "<N>Mi"；非法时 params 里保留键和原文，让开关仍显示开启、提交校验
  // 明确报错，而不是把清空/中间态误当成「关闭开关」。
  const [chunkSizeDraft, setChunkSizeDraft] = useState('')
  const [saving, setSaving] = useState(false)
  const [error, setError] = useState('')
  // 每个用户名的存在性：undefined=未校验；true=存在；false=不存在。
  const [userExists, setUserExists] = useState<Record<string, boolean>>({})

  const { data: remotesData, isFetchedAfterMount: remotesFetched, error: remotesError } = useQuery({
    queryKey: ['remotes', 'all'],
    queryFn: () => listRemotes(1, 100),
    refetchInterval: (query) => {
      if (mode !== 'edit') return false
      const remote = query.state.data?.items.find((r) => r.id === id)
      return remote?.sync?.status === 'running' ? 3000 : false
    },
  })
  const syncing = mode === 'edit' && remotesData?.items.find((r) => r.id === id)?.sync?.status === 'running'
  // view 模式复用同一套表单，只是整体只读并且没有保存按钮：远端详情就是
  // 「修改页的只读形态」，不必再维护一份展示组件。
  const readonly = mode === 'view'

  // edit/clone 只在首次拿到该远端（或 edit/clone 模式切换）时填充表单；
  // remotes 列表被 SSE 无差别 invalidate 后 refetch 返回新数组引用，不得覆盖
  // 用户已编辑的内容。edit/clone/create 路由渲染同一组件类型，React 复用实例
  // 不卸载：填充 key 必须含 mode，避免 edit↔clone 切换后残留对方的数据；
  // 等待 isFetchedAfterMount 则避免挂载时命中的 React Query 旧缓存抢先标记
  // 已填充，导致 refetch 返回的最新配置被跳过。注意：isFetchedAfterMount 在
  // 挂载后任一次 fetch 结束就置 true（失败也计入 errorUpdateCount，v5
  // queryObserver.ts 实现），且缓存命中时 status 仍是 success/isError=false，
  // 因此“缓存存在 + 刷新失败”场景只能靠 error 字段拦截，否则会用旧缓存填充。
  const filledRemoteRef = useRef<string | null>(null)
  const remotesErrorNotifiedRef = useRef(false)
  useEffect(() => {
    if (mode === 'create') {
      if (filledRemoteRef.current !== null) {
        // 复用实例从 edit/clone 切到 create：重置表单，避免残留上一个远端的配置
        filledRemoteRef.current = null
        remotesErrorNotifiedRef.current = false
        setName('')
        setType('s3')
        setRegion('idc')
        setParams({})
        setMountList([''])
        setAllowedUserRows([''])
        setUserExists({})
        setPathAlias('')
        setPathPrefix('')
        setDeclinedDefaults([])
        setChunkSizeDraft('')
        // 播种标记必须一起清空：否则「visit edit → 回到 /remotes/new」时
        // previousType 仍是旧值，seeding effect 直接早退，新表单一个默认值都不
        // 勾选 —— 包括 no_check_bucket 那个会导致上传 TooManyBuckets 的项。
        defaultsSeededTypeRef.current = null
      }
      return
    }
    if (remotesError) {
      if (!remotesErrorNotifiedRef.current) {
        remotesErrorNotifiedRef.current = true
        toast('远端配置加载失败，请刷新页面重试', 'error')
      }
      return
    }
    remotesErrorNotifiedRef.current = false
    if (!remotesFetched) return
    const remote = (remotesData?.items || []).find((r) => r.id === id)
    if (!remote) return
    const key = `${mode}:${remote.id}`
    if (filledRemoteRef.current === key) return
    filledRemoteRef.current = key
    setName(remote.name)
    setType(remote.type)
    setRegion(remote.params?.dm_region || 'idc')
    setParams({ ...remote.params })
    setMountList(remote.mount_points?.length ? [...remote.mount_points] : [''])
    setAllowedUserRows(remote.allowed_users?.length ? [...remote.allowed_users] : [''])
    setUserExists({})
    setPathAlias(remote.params?.dm_path_display || '')
    setPathPrefix(remote.params?.dm_path_actual || '')
    // 打开已有远端时由 params 回填输入框；非法历史值保留原样以便修正。
    setChunkSizeDraft(chunkSizeDraftFromParam(remote.params?.chunk_size || ''))
    // 已保存的拒绝清单还原成开关状态；缺失即为空（该远端未拒绝任何默认值）。
    setDeclinedDefaults(
      (remote.params?.['dm_defaults_disabled'] || '')
        .split(',')
        .map((k) => k.trim())
        .filter(Boolean),
    )
    if (mode === 'clone') setName(`${remote.name}-copy`)
  }, [mode, id, remotesData, remotesFetched, remotesError])

  // 生效的 rclone 后端类型：开了 SFTP 的文件系统远端被下发为 sftp 后端，服务端
  // 也按这一类型给它默认值，所以候选必须按同样规则取，否则这类远端会整段漏掉。
  const effectiveDefaultType = type === 'local' && params.sftp_enabled === 'true' ? 'sftp' : type
  const effectiveDefaultCandidates =
    defaultTypes.find((entry) => entry.type === effectiveDefaultType)?.candidates ?? []

  // 首次创建时把候选项全部勾上：需求是「新远端默认采用服务端推荐值」，而开关
  // 反映的是 params 里有没有该键，所以必须真的写进 params，而不是只画一个勾。
  // 按「生效类型 + 具体候选集合」记一次标记：创建页切到 s3/local、勾上 SFTP 都会
  // 改变候选集合，届时才能把新出现的一组再预置一次；用户在此之后的手动开关
  // 因为标记已存在而不会被覆盖。
  useEffect(() => {
    if (mode !== 'create') return
    if (defaultTypes.length === 0) return
    const previousType = defaultsSeededTypeRef.current
    if (previousType === effectiveDefaultType) return
    // 注意不能因为当前类型没有候选就提前返回：local 恰好没有默认值，从 s3 切过来
    // 时正是要在这里把 s3 的键撤掉。没有候选 + 之前也没播种过 = 无事可做。
    const switchedType = previousType !== null
    if (effectiveDefaultCandidates.length === 0 && !switchedType) return
    defaultsSeededTypeRef.current = effectiveDefaultType
    setParams((prev) => {
      const next = { ...prev }
      // 同一表单实例从 s3 切到 local（或反过来）时，上一个类型预置的键必须撤掉：
      // env_auth 之于文件系统远端、disable_hashcheck 之于 s3 都是工作节点会拒绝
      // 的无效参数，留着会让保存直接失败。只撤「其它类型提供、当前类型不提供」
      // 的键，用户自己填的同名值不受影响。
      if (switchedType) {
        const offered = new Set(effectiveDefaultCandidates.map((c) => c.key))
        for (const entry of defaultTypes) {
          for (const candidate of entry.candidates) {
            // chunk_size 由本组控件直接编辑，切走类型后不论改过什么值都要撤掉，
            // 否则会被带进不支持该参数的 local/sftp 配置。
            if (!offered.has(candidate.key) && (candidate.key === S3_CHUNK_SIZE_KEY || next[candidate.key] === candidate.value)) {
              delete next[candidate.key]
            }
          }
        }
      }
      for (const candidate of effectiveDefaultCandidates) {
        if (!(candidate.key in next)) next[candidate.key] = candidate.value
      }
      return next
    })
    // 创建模式首次为 S3 播种默认值时，输入框同步显示默认值（单位 Mi）。
    if (mode === 'create' && effectiveDefaultType === 's3') {
      const defaultChunk = effectiveDefaultCandidates.find((entry) => entry.key === S3_CHUNK_SIZE_KEY)
      if (defaultChunk) setChunkSizeDraft(chunkSizeDraftFromParam(defaultChunk.value))
    }
  }, [mode, effectiveDefaultType, effectiveDefaultCandidates, defaultTypes])

  function setDefaultEnabled(key: string, enabled: boolean) {
    setDeclinedDefaults((prev) => (enabled ? prev.filter((k) => k !== key) : [...new Set([...prev, key])]))
    // 开启即立刻写入默认值，让表单各字段马上反映将要提交的内容；关闭则移除，
    // 避免「已关闭但仍带着旧值」这种自相矛盾的状态被保存。
    const candidate = effectiveDefaultCandidates.find((entry) => entry.key === key)
    setParams((p) => {
      const next = { ...p }
      if (enabled && candidate) next[key] = candidate.value
      // 关闭时只移除「仍是默认值」的键，与后端 applyDeclinedDefaults 保持一致：
      // 用户若已把默认值改成别的手填值，那是一次明确的编辑，不该因为取消勾选
      // 而被丢掉。前后端在这里必须同规则，否则后端想保也保不住（前端已删）。
      // chunk_size 的数值就在这个开关旁边编辑，关闭开关表示「不发送这个参数」，
      // 因此无论当前是 64Mi 还是用户改过的 200Mi 都要移除；其余候选项维持
      // 「手改值不随关闭丢失」的既有规则。
      if (!enabled && candidate && (key === S3_CHUNK_SIZE_KEY || next[key] === candidate.value)) {
        delete next[key]
      }
      return next
    })
    if (key === S3_CHUNK_SIZE_KEY && enabled && candidate) {
      setChunkSizeDraft(chunkSizeDraftFromParam(candidate.value))
    }
  }

  function setParam(key: string, value: string) {
    setParams((p) => ({ ...p, [key]: value }))
  }

  function handleChunkSizeChange(text: string) {
    // 合法输入（纯数字或 200M/200MiB 这类 rclone 写法）统一回显成整数 Mi，
    // 让输入框内容与旁边固定的 "Mi" 后缀一致；非法输入保留原文便于修正。
    setChunkSizeDraft(chunkSizeDraftFromParam(text))
    setParams((p) => {
      if (!(S3_CHUNK_SIZE_KEY in p)) return p
      const parsed = parseS3ChunkSize(text)
      if (parsed.ok) return { ...p, [S3_CHUNK_SIZE_KEY]: formatS3ChunkSizeMi(parsed.value) }
      // 非法草稿：保留 key（表示开关仍然开启），值写成输入原文，
      // 这样提交时会进入校验分支阻止保存，而不是被静默丢弃。
      return { ...p, [S3_CHUNK_SIZE_KEY]: text }
    })
    if (error === S3_CHUNK_SIZE_ERROR) setError('')
  }

  function toggleParam(key: string, on: boolean, onValue = 'true') {
    setParams((p) => {
      if (on) return { ...p, [key]: onValue }
      const { [key]: _drop, ...rest } = p
      return rest
    })
  }

  // dm_ 前缀是控制面元数据，不是 rclone 参数。它们各有专门的提交路径：
  // dm_region 来自区域选择、dm_path_* 来自别名输入、dm_defaults_disabled 来自
  // 开关状态。这里必须剔除，否则整份 params 原样回传会让后端把请求自己带的
  // 旧记录当成「存储中的决定」，开关就被静默撤销了。
  function isControlPlaneParam(key: string) {
    return key.startsWith('dm_')
  }

  function collectParams() {
    const collected: Record<string, string> = {}
    for (const [k, v] of Object.entries(params)) {
      if (isControlPlaneParam(k)) continue
      const trimmed = (v || '').trim()
      if (trimmed) collected[k] = trimmed
    }
    return collected
  }

  const normalizedRows = useMemo(() => normalizeAllowedUsers(allowedUserRows), [allowedUserRows])
  // 「用户不存在」行：仅在每行目录校验完成后才计入（见 UserRow 的 onVerify）。
  // 管理员操作：仅用于提示，不阻断创建/更新。
  const missingUsers = normalizedRows.filter((u) => userExists[u] === false)
  // 重复用户名：第二次及以后出现的位置标记出来（大小写、空白已归一）。
  // 仅提示，提交时 normalizeAllowedUsers 会按首次出现去重。
  const duplicateRowIndexes = useMemo(() => {
    const seen = new Set<string>()
    const dupes = new Set<number>()
    allowedUserRows.forEach((raw, index) => {
      const key = raw.trim().toLowerCase()
      if (!key) return
      if (seen.has(key)) dupes.add(index)
      else seen.add(key)
    })
    return dupes
  }, [allowedUserRows])

  // UserRow 校验结果回传：记录存在性，供输入时角标与提交时汇总 warning 使用。
  function handleVerify(username: string, exists: boolean) {
    setUserExists((prev) => ({ ...prev, [username]: exists }))
  }

  async function submit() {
    if (syncing || saving) return
    if (mode !== 'create' && (!remotesFetched || remotesError)) return
    setError('')
    if (!name.trim()) { setError('请填写名称'); return }
    if (!region) { setError('请选择远端区域'); return }
    const aliasErr = aliasFieldsError()
    if (aliasErr) { setError(aliasErr); return }
    // 分片大小只在开关开启（params 中存在该键）时校验：老远端可能从未写过
    // 这个键，保存时不应被强迫补写。合法值统一规范成 "<N>Mi"，非法值明确
    // 阻止提交并给出中文提示。
    let normalizedChunkSize = ''
    if (type === 's3' && S3_CHUNK_SIZE_KEY in params) {
      const parsed = parseS3ChunkSize(params[S3_CHUNK_SIZE_KEY])
      if (!parsed.ok) {
        setError(S3_CHUNK_SIZE_ERROR)
        return
      }
      normalizedChunkSize = formatS3ChunkSizeMi(parsed.value)
    }
    const finalParams = collectParams()
    if (normalizedChunkSize) finalParams[S3_CHUNK_SIZE_KEY] = normalizedChunkSize
    finalParams.dm_region = region
    const cleanMountList = mountList.map((s) => s.trim()).filter(Boolean)
    const cleanAllowedUsers = normalizedRows
    // 管理员配置白名单：无登录记录、重复用户名都只给 warning，不阻止保存。
    if (missingUsers.length > 0) {
      toast(`以下认证用户没有登录记录，可能不存在：${missingUsers.join('、')}`, 'warn')
    }
    if (duplicateRowIndexes.size > 0) {
      toast(`认证用户有重复项，已自动去重（保留首次出现）`, 'warn')
    }

    if (type === 'local') {
      if (cleanMountList.length === 0) {
        setError('文件系统远端至少需要一个挂载点')
        return
      }
      if (finalParams.sftp_enabled === 'true') {
        if (!finalParams.host || !finalParams.user) {
          setError('开启 SFTP 时请完整填写：host、user')
          return
        }
      }
    }

    setSaving(true)
    try {
      const paramsWithAlias = { ...finalParams }
      if (pathAlias.trim() && pathPrefix.trim()) {
        paramsWithAlias.dm_path_display = pathAlias.trim()
        paramsWithAlias.dm_path_actual = pathPrefix.trim()
      } else {
        delete paramsWithAlias.dm_path_display
        delete paramsWithAlias.dm_path_actual
      }
      // 只提交当前类型真正提供的候选项；切换类型后残留的旧键不应被记录成
      // 「已关闭」，否则它会在指回该类型时意外出现。
      //
      // 空数组也照常提交：省略会让后端走「保留存储中的决定」分支，而前端才是
      // 用户本次意图的权威。显式空数组的语义是「清空」，后端已支持。
      const declinedForType = declinedDefaults.filter((key) =>
        effectiveDefaultCandidates.some((candidate) => candidate.key === key),
      )
      const body = {
        name: name.trim(), type, params: paramsWithAlias,
        mount_points: cleanMountList, allowed_users: cleanAllowedUsers,
        defaults_disabled: declinedForType,
      }
      mode === 'edit' && id
        ? await updateRemote(id, { ...body, name: name.trim() })
        : await createRemote(body)
      const needsSync = type !== 'local' || finalParams.sftp_enabled === 'true'
      toast(needsSync ? '远端已保存，正在后台同步工作节点配置' : '远端已保存', 'success')
      void queryClient.invalidateQueries({ queryKey: ['remotes'] })
      navigate('/remotes')
    } catch (e) {
      setError(`${mode === 'create' ? '创建失败' : '更新失败'}: ${(e as Error).message}`)
    } finally {
      setSaving(false)
    }
  }

  // 别名本地校验：只填其一给出提示（后端同样强制）；不能相同。
  function aliasFieldsError(): string {
    const alias = pathAlias.trim()
    const prefix = pathPrefix.trim()
    if (alias && !prefix) return 'dm_path_display 与 dm_path_actual 必须同时填写，或同时留空'
    if (!alias && prefix) return 'dm_path_display 与 dm_path_actual 必须同时填写，或同时留空'
    if (alias && prefix && alias === prefix) return 'dm_path_display 与 dm_path_actual 不能相同'
    if (alias && prefix && prefix.startsWith(alias)) return 'dm_path_actual 不能以 dm_path_display 开头（否则会被重复替换）'
    // 尾斜杠只是强烈建议（后端不强制）：带 "/" 的 dm_path_actual 与不带 "/" 的
    // 实际根路径混用时，别名根可能还原不出来，见 aliased.go 的 TODO(alias-trailing-slash)。
    return ''
  }

  const title = mode === 'create' ? '添加远端' : mode === 'clone' ? '复制远端' : mode === 'view' ? '远端详情' : '修改远端'
  const regionsLoaded = regionsQuery.isLoading
  const ready = mode === 'create' || (!regionsLoaded && remotesFetched && !remotesError)

  return (
    <div className="dm-form-surface space-y-3">
      <div className="flex items-center gap-3 rounded-[var(--radius-card)] border border-border bg-card px-4 py-3 shadow-[var(--shadow-card)]">
        <Link to="/remotes" aria-label="返回" className="flex h-8 w-8 shrink-0 items-center justify-center rounded-[var(--radius-control)] border border-border-strong text-text-sub transition-colors hover:border-text-hint hover:bg-surface-sub hover:text-brand">
          <ArrowLeftIcon />
        </Link>
        <div>
          <h1 className="text-[21px] font-semibold leading-6 tracking-tight text-text">{title}</h1>
          <p className="text-[13px] text-text-muted">配置 rclone 远端，保存后自动同步到所有工作节点</p>
        </div>
      </div>

      <div className="rounded-[var(--radius-card)] border border-border bg-card p-5 shadow-[var(--shadow-card)]">
        {!ready ? (
          <div className="py-8 text-center text-[15px] text-text-muted">加载中…</div>
        ) : (
          <fieldset disabled={saving || syncing || readonly} className="min-w-0">
            {syncing && <p role="status" className="mb-3 text-[13px] text-brand">远端配置同步中，完成后可修改</p>}
            <div className="grid grid-cols-2 items-start gap-6">
              <section className="min-w-0">
                <h2 className="mb-4 font-semibold text-text">基本信息</h2>
                <div className="grid grid-cols-2 gap-x-5 gap-y-4">
                  <label className="block min-w-0 text-[14px] font-medium text-text-sub">
                    类型<span className="text-failed">*</span>
                    <select value={type} onChange={(e) => setType(e.target.value)} disabled={mode === 'edit' || readonly} className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-1.5 text-[15px] disabled:bg-surface-sub">
                      <option value="s3">S3 对象存储</option><option value="local">文件系统</option>
                    </select>
                  </label>
                  <label className="block min-w-0 text-[14px] font-medium text-text-sub">
                    区域<span className="text-failed">*</span>
                    <select value={region} onChange={(e) => setRegion(e.target.value)} className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong bg-card px-2 py-1.5 text-[15px]">
                      {regions.map((r) => <option key={r.id} value={r.code}>{r.name}</option>)}
                    </select>
                  </label>
                </div>

                <label className="mt-4 block w-full text-[14px] font-medium text-text-sub">
                  名称<span className="text-failed">*</span>
                  <input value={name} onChange={(e) => setName(e.target.value)} disabled={mode === 'edit' || readonly} placeholder="如 my-s3" className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[15px] disabled:bg-surface-sub" />
                </label>

                <div className="mt-5 w-full border-t border-border pt-4">
                  <div className="text-[14px] font-medium text-text-sub">路径别名（展示路径 / 实际路径）</div>
                  <div className="mt-2 grid grid-cols-1 gap-3 sm:grid-cols-2">
                    <Field
                      label="dm_path_display"
                      value={pathAlias}
                      onChange={setPathAlias}
                      placeholder="展示/输入路径，建议以 / 结尾，如 /mnt/public-data/ 或 /sharedfs/"
                    />
                    <Field
                      label="dm_path_actual"
                      value={pathPrefix}
                      onChange={setPathPrefix}
                      placeholder="实际存储路径，建议同样以 / 结尾，如 /mnt/public-data-a1/ 或 cfs-volume-a/"
                    />
                  </div>
                  <p className="mt-2 text-[12px] leading-5 text-text-muted">
                    <code className="rounded-[var(--radius-control)] bg-surface-sub px-1">remote:&lt;dm_path_display&gt;/子路径</code> 提交后按 <code className="rounded-[var(--radius-control)] bg-surface-sub px-1">dm_path_actual</code> 执行，其余路径透传；留空关闭。两者须同时填写、不能相同，且 actual 不能以 display 开头；文件系统远端要求 actual 是所有挂载点的公共前缀（如 /mnt/）。
                    <br />
                    <span className="text-text-muted">建议两者都以 <code className="rounded-[var(--radius-control)] bg-surface-sub px-1">/</code> 结尾</span>：表示这是一个目录前缀，能清楚区分同名兄弟路径（如 <code className="rounded-[var(--radius-control)] bg-surface-sub px-1">/data/</code> 不会匹配 <code className="rounded-[var(--radius-control)] bg-surface-sub px-1">/data-backup/</code>）。省略结尾的 / 也能正常工作；但若 <code className="rounded-[var(--radius-control)] bg-surface-sub px-1">dm_path_actual</code> 带 /、实际填写的路径不带 /，别名根可能解析失败。
                  </p>
                </div>
                <div className="mt-5 w-full border-t border-border pt-4">
                  <div className="text-[14px] font-medium text-text-sub">认证用户</div>
                  <div className="mt-2 space-y-2">
                    {allowedUserRows.map((u, i) => (
                      <UserRow
                        key={i}
                        number={i + 1}
                        value={u}
                        duplicate={duplicateRowIndexes.has(i)}
                        onChange={(v) => setAllowedUserRows((prev) => prev.map((row, idx) => (idx === i ? v : row)))}
                        onRemove={() => setAllowedUserRows((prev) => (prev.length === 1 ? [''] : prev.filter((_, idx) => idx !== i)))}
                        onVerify={handleVerify}
                      />
                    ))}
                  </div>
                  <button
                    type="button"
                    onClick={() => setAllowedUserRows((prev) => [...prev, ''])}
                    aria-label="添加认证用户"
                    className="mt-2 flex h-[30px] w-[30px] items-center justify-center rounded-[var(--radius-control)] border border-dashed border-text-muted text-[20px] font-medium leading-none text-brand transition-colors hover:border-brand hover:bg-info-bg"
                  >
                    +
                  </button>
                  <p className="mt-2 text-[12px] leading-5 text-text-muted">留空表示全部认证用户可用；仅对非管理员生效，管理员不受限制。输入用户名会按登录用户目录动态补全；没有登录记录的用户会提示警告，但不阻止保存。</p>
                </div>
              </section>
              <section className="min-w-0 border-l border-border pl-6">
                <h2 className="font-semibold text-text">{type === 's3' ? 'S3 连接配置' : '文件系统配置'}</h2>
                {type === 's3' && (
                  <div className="mt-5 w-full space-y-4">
                    <Field label="provider" value={params.provider || ''} onChange={(v) => setParam('provider', v)} placeholder="如 AWS、Minio、Alibaba" />
                    <Field label="endpoint" value={params.endpoint || ''} onChange={(v) => setParam('endpoint', v)} placeholder="如 https://s3.amazonaws.com" />
                    <Field label="access_key_id" value={params.access_key_id || ''} onChange={(v) => setParam('access_key_id', v)} placeholder="Access Key" />
                    <Field label="secret_access_key" value={params.secret_access_key || ''} onChange={(v) => setParam('secret_access_key', v)} placeholder="Secret Key" password />
                    <Field label="region" value={params.region || ''} onChange={(v) => setParam('region', v)} placeholder="如 us-east-1" />
                    <label className="flex items-start gap-2 text-[14px] font-medium text-text-sub">
                      <input
                        type="checkbox"
                        checked={params.force_path_style === 'false'}
                        onChange={(e) => toggleParam('force_path_style', e.target.checked, 'false')}
                        className="mt-0.5 h-4 w-4 rounded-[var(--radius-control)] border-text-hint"
                      />
                      <span>
                        Virtual Hosted Style
                        <span className="mt-1 block text-[12px] font-normal leading-5 text-text-muted">勾选后以虚拟主机风格访问（force_path_style=false），适用于 AWS S3。Minio、Ceph RGW 等自建存储无需勾选。</span>
                      </span>
                    </label>
                  </div>
                )}
                {type === 's3' && (
                  <DefaultCandidates
                    type="s3"
                    candidates={effectiveDefaultCandidates}
                    params={params}
                    declined={declinedDefaults}
                    onToggle={setDefaultEnabled}
                    chunkSizeDraft={chunkSizeDraft}
                    onChunkSizeChange={handleChunkSizeChange}
                    chunkSizeError={
                      S3_CHUNK_SIZE_KEY in params ? validateS3ChunkSize(params[S3_CHUNK_SIZE_KEY]) : ''
                    }
                    readonly={readonly}
                  />
                )}
                {type === 'local' && (
                  <div className="mt-5 w-full">
                    <div className="text-[14px] font-medium text-text-sub">挂载点</div>
                    <div className="mt-2 space-y-2">
                      {mountList.map((m, i) => (
                        <div key={i} className="flex items-center gap-2">
                          <input
                            aria-label={`挂载点 ${i + 1}`}
                            value={m}
                            onChange={(e) => setMountList((prev) => prev.map((v, idx) => (idx === i ? e.target.value : v)))}
                            placeholder="如 /data/storage"
                            className="w-full flex-1 rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[15px]"
                          />
                          <button type="button" onClick={() => setMountList((prev) => (prev.length === 1 ? [''] : prev.filter((_, idx) => idx !== i)))} className="shrink-0 rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[13px] text-text-muted hover:border-danger-border hover:text-failed">
                            删除
                          </button>
                        </div>
                      ))}
                    </div>
                    <button
                      type="button"
                      onClick={() => setMountList((prev) => [...prev, ''])}
                      aria-label="添加挂载点"
                      className="mt-2 flex h-[30px] w-[30px] items-center justify-center rounded-[var(--radius-control)] border border-dashed border-text-muted text-[20px] font-medium leading-none text-brand transition-colors hover:border-brand hover:bg-info-bg"
                    >
                      +
                    </button>
                    <p className="mt-2 text-[12px] leading-5 text-text-muted">容器部署时填写容器内 mountPath；裸金属部署时填写工作节点可直接访问的本地绝对路径。Server 会主动查询各工作节点的挂载点并核对。</p>

                    <div className="mt-5 border-t border-border pt-4">
                      <label className="flex items-start gap-2 text-[14px] font-medium text-text-sub">
                        <input
                          type="checkbox"
                          checked={params.sftp_enabled === 'true'}
                          onChange={(e) => toggleParam('sftp_enabled', e.target.checked, 'true')}
                          className="mt-0.5 h-4 w-4 rounded-[var(--radius-control)] border-text-hint"
                        />
                        <span>
                          开启 SFTP 访问
                          <span className="mt-1 block text-[12px] font-normal leading-5 text-text-muted">同一份存储既可被同区域工作节点本地直读写，也可跨区域通过 SFTP 访问。开启后填写 SFTP 连接方式；服务器端以与挂载点相同的绝对路径暴露，无需另配根目录。</span>
                        </span>
                      </label>
                    </div>
                    {params.sftp_enabled === 'true' && (
                      <div className="mt-4 w-full space-y-4">
                        <Field label="host" value={params.host || ''} onChange={(v) => setParam('host', v)} placeholder="SFTP 服务器地址" required />
                        <Field label="user" value={params.user || ''} onChange={(v) => setParam('user', v)} placeholder="SSH 用户名" required />
                        <Field label="port" value={params.port || ''} onChange={(v) => setParam('port', v)} placeholder="SSH 端口，默认 22" />
                        <Field label="key_file" value={params.key_file || ''} onChange={(v) => setParam('key_file', v)} placeholder="私钥路径" hint="工作节点上已有的私钥文件路径，rclone 用它登录 SFTP。请确保该文件已存在于各工作节点，且对应公钥已加入服务器 authorized_keys。" />
                        <DefaultCandidates
                          type="sftp"
                          candidates={effectiveDefaultCandidates}
                          params={params}
                          declined={declinedDefaults}
                          onToggle={setDefaultEnabled}
                          readonly={readonly}
                        />
                      </div>
                    )}
                  </div>
                )}
              </section>
            </div>
            {/* view 模式不渲染底部操作区：详情页只是只读展示，顶部已有返回箭头，
                右下角的「返回 / 修改」是多余的。 */}
            {!readonly && (
              <div className="mt-5 border-t border-border pt-4">
                {error && (
                  <div role="alert" className="mb-3 flex items-center gap-2 rounded-[var(--radius-card)] border border-danger-border bg-danger-bg px-3 py-2 text-[14px] text-danger-text">
                    <span aria-hidden>⚠</span>
                    <span>{error}</span>
                  </div>
                )}
                <div className="flex justify-end gap-2">
                  <Link to="/remotes" className="inline-flex h-8 items-center rounded-[var(--radius-control)] border border-border-strong px-3 text-[13px] text-text-sub">取消</Link>
                  <button type="button" onClick={submit} disabled={saving || syncing} className="inline-flex h-8 items-center rounded-[var(--radius-control)] bg-brand px-3 text-[13px] text-card disabled:opacity-50">{saving ? '保存中…' : '保存远端'}</button>
                </div>
              </div>
            )}
          </fieldset>
        )}
      </div>
    </div>
  )
}

function normalizeAllowedUsers(rows: string[]): string[] {
  const seen = new Set<string>()
  const out: string[] = []
  for (const raw of rows) {
    const user = raw.trim().toLowerCase()
    if (!user || seen.has(user)) continue
    seen.add(user)
    out.push(user)
  }
  return out
}

// UserRow renders one whitelist username with the same row layout as the
// mount-point editor, plus dynamic autocomplete fed by the admin-only user
// directory. Choosing an option commits it and verifies the name.
function UserRow({ number, value, duplicate, onChange, onRemove, onVerify }: {
  number: number
  value: string
  // duplicate marks a username already present on an earlier row. It is a
  // warning only: the whitelist is deduplicated when saving, so a repeated
  // entry is harmless but usually a typo the admin wants to see.
  duplicate: boolean
  onChange: (v: string) => void
  onRemove: () => void
  onVerify: (username: string, exists: boolean) => void
}) {
  const [query, setQuery] = useState(sanitizeUserToken(value))
  const [focused, setFocused] = useState(false)
  const [activeIndex, setActiveIndex] = useState(-1)
  const [selected, setSelected] = useState<string | null>(null)
  const rowRef = useRef<HTMLDivElement>(null)

  // Directory data is shared across all rows via the React Query cache.
  const { data: users = [], isFetched: dirFetched, error: dirError } = useQuery({
    queryKey: ['users'],
    queryFn: () => listKnownUsers(),
    staleTime: 60_000, // Everyone shares one directory; refresh at most once a minute.
    retry: false,
  })

  const knownUsernames = useMemo(() => new Set(users.map((u) => u.username)), [users])

  function verify(user: string) {
    const key = user.trim().toLowerCase()
    if (!key) return
    // 目录仍在加载/不可用时暂不判定：加载完成后 useEffect 会补一次校验；
    // 目录彻底不可用（403/网络错误）则放弃校验、不阻断管理员保存。
    if (!dirFetched || dirError) return
    const exists = knownUsernames.has(key)
    onVerify(key, exists)
    if (!exists) {
      toast(`用户“${key}”没有登录记录，可能不存在；保存后该用户将无法使用此远端`, 'warn')
    }
  }

  const q = query.trim().toLowerCase()
  const suggestions = useMemo(() => {
    if (selected || !q) return []
    const matches = users.filter((u) => u.username.startsWith(q))
    const exact = users.filter((u) => u.username === q)
    if (exact.length > 0) return [] // Already typed a complete known username.
    return matches.slice(0, 8).sort((a, b) => a.username.localeCompare(b.username))
  }, [users, q, selected])

  useEffect(() => {
    setQuery(sanitizeUserToken(value))
  }, [value])

  // 编辑/复制回填的用户没有输入事件：目录到手后补一次存在性校验。
  useEffect(() => {
    if (!dirFetched || dirError) return
    if (value.trim()) verify(value)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [dirFetched, dirError])

  function dismiss() {
    setFocused(false)
    setActiveIndex(-1)
    if (value.trim()) {
      verify(value)
    }
  }

  function choose(item: KnownUser) {
    setSelected(item.username)
    onChange(item.username)
    setQuery(item.username)
    setActiveIndex(-1)
    setFocused(false)
    verify(item.username)
  }

  function onKeyDown(e: KeyboardEvent<HTMLInputElement>) {
    if (e.key === 'ArrowDown') {
      e.preventDefault()
      setFocused(true)
      setActiveIndex((i) => Math.min(i + 1, suggestions.length - 1))
    } else if (e.key === 'ArrowUp') {
      e.preventDefault()
      setActiveIndex((i) => Math.max(i - 1, 0))
    } else if (e.key === 'Enter') {
      if (suggestions[activeIndex]) {
        e.preventDefault()
        choose(suggestions[activeIndex])
      } else {
        dismiss()
      }
    } else if (e.key === 'Escape') {
      setFocused(false)
      setActiveIndex(-1)
    }
  }

  function handleClickOutside(event: MouseEvent) {
    if (event.target instanceof Node && !rowRef.current?.contains(event.target)) {
      setFocused(false)
      setActiveIndex(-1)
    }
  }
  useEffect(() => {
    document.addEventListener('mousedown', handleClickOutside)
    return () => document.removeEventListener('mousedown', handleClickOutside)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  const unknown = q !== '' && selected === null && suggestions.length === 0 && !knownUsernames.has(q) && dirFetched && !dirError
  const flagged = unknown || duplicate
  return (
    <div ref={rowRef} className="relative flex items-center gap-2">
      <input
        aria-label={`认证用户 ${number}`}
        value={value}
        onChange={(e) => {
          const v = sanitizeUserToken(e.target.value)
          onChange(v)
          setQuery(v)
          setSelected(null)
          setFocused(true)
          setActiveIndex(-1)
        }}
        onKeyDown={onKeyDown}
        onBlur={dismiss}
        onFocus={() => setFocused(true)}
        placeholder="IAM 用户名"
        autoComplete="off"
        className={`w-full flex-1 rounded-[var(--radius-control)] border px-2 py-1.5 text-[15px] ${flagged ? 'border-queued bg-warn-bg' : 'border-border-strong bg-card'}`}
      />
      {unknown && (
        <span
          className="shrink-0 text-queued"
          role="img"
          aria-label="暂无登录记录，可能不存在"
          title="暂无登录记录，可能不存在；管理员操作，保存时仅提示警告"
        >
          <WarningIcon size={16} />
        </span>
      )}
      {duplicate && !unknown && (
        <span
          className="shrink-0 text-queued"
          role="img"
          aria-label="用户名重复"
          title="该用户名已在上面填写，保存时会自动去重"
        >
          <WarningIcon size={16} />
        </span>
      )}
      {focused && suggestions.length > 0 && (
        <ul role="listbox" aria-label={`认证用户 ${number} 补全`} className="absolute left-0 top-full z-10 mt-1 max-h-[180px] w-[calc(100%-62px)] overflow-auto rounded-[var(--radius-control)] border border-border-strong bg-card p-1 shadow-lg">
          {suggestions.map((item, i) => (
            <li key={item.username} role="option" aria-selected={i === activeIndex} onMouseDown={(e) => { e.preventDefault(); choose(item) }} onMouseEnter={() => setActiveIndex(i)}
              className={`cursor-pointer rounded-[var(--radius-control)] px-2 py-1 text-left text-[14px] ${i === activeIndex ? 'bg-info-bg text-brand' : 'text-text-body hover:bg-surface-sub'}`}>
              {item.username}
              {item.display_name ? <span className="ml-2 text-[12px] text-text-muted">{item.display_name}</span> : null}
            </li>
          ))}
        </ul>
      )}
      <button type="button" onClick={onRemove} className="shrink-0 rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[13px] text-text-muted hover:border-danger-border hover:text-failed">
        删除
      </button>
    </div>
  )
}

function sanitizeUserToken(u: string): string {
  return (u || '').split(/\s+/)[0] || ''
}

/**
 * Server-provided rclone parameter candidates, rendered inside the backend's own
 * section so a switch sits next to the fields it belongs to. Candidates come from
 * the server's [remote_defaults.*] sections; the switch reflects whether the key
 * is present in the remote's params, which is the only thing that decides
 * behaviour.
 *
 * readonly renders the same decisions on the detail page, because "which of these
 * is on" is part of what a remote *is* and would otherwise only be visible while
 * editing.
 */
function DefaultCandidates({ type, candidates, params, declined, onToggle, chunkSizeDraft, onChunkSizeChange, chunkSizeError, readonly }: {
  type: string
  candidates: RemoteDefaultCandidate[]
  params: Record<string, string>
  declined: string[]
  onToggle?: (key: string, enabled: boolean) => void
  chunkSizeDraft?: string
  onChunkSizeChange?: (text: string) => void
  chunkSizeError?: string
  readonly?: boolean
}) {
  if (candidates.length === 0) return null
  return (
    <div className="mt-5 w-full border-t border-border pt-4">
      <div className="text-[14px] font-medium text-text-sub">服务端默认参数（{type}）</div>
      <p className="mt-1 text-[12px] leading-5 text-text-muted">
        以下默认值来自服务端配置 <code className="rounded-[var(--radius-control)] bg-surface-sub px-1">[remote_defaults.{type}]</code>。
        {readonly
          ? '开关反映该远端 params 的当前状态。'
          : '开启会把默认值写入参数，关闭会移除并记为「已关闭」。修改服务端配置不会回改已保存的远端，只有在这里手动开关才会生效。'}
      </p>
      <div className="mt-3 space-y-3">
        {candidates.map((candidate) => {
          const enabled = candidate.key in params
          if (candidate.key === S3_CHUNK_SIZE_KEY) {
            const inputValue = chunkSizeDraft !== undefined
              ? chunkSizeDraft
              : chunkSizeDraftFromParam(enabled ? (params[candidate.key] ?? '') : candidate.value)
            return (
              <div key={candidate.key} className="flex items-start gap-2 text-[14px] font-medium text-text-sub">
                <input
                  type="checkbox"
                  aria-label={candidate.label}
                  checked={enabled}
                  disabled={readonly || !onToggle}
                  onChange={(e) => onToggle?.(candidate.key, e.target.checked)}
                  className="mt-0.5 h-4 w-4 rounded-[var(--radius-control)] border-text-hint disabled:opacity-60"
                />
                <span className="min-w-0">
                  <span className="inline-flex flex-wrap items-center gap-2">
                    {candidate.label}
                    {readonly || !onChunkSizeChange ? (
                      <code className="rounded-[var(--radius-control)] bg-surface-sub px-1 text-[12px] font-normal text-text-muted">
                        {candidate.key} = {enabled ? params[candidate.key] : candidate.value}
                      </code>
                    ) : (
                      <span className="inline-flex items-center gap-1.5">
                        <code className="rounded-[var(--radius-control)] bg-surface-sub px-1 text-[12px] font-normal text-text-muted">
                          {candidate.key} =
                        </code>
                        <input
                          type="text"
                          inputMode="numeric"
                          aria-label="chunk_size（Mi）"
                          aria-invalid={Boolean(chunkSizeError)}
                          value={inputValue}
                          disabled={!enabled}
                          onChange={(e) => onChunkSizeChange(e.target.value)}
                          className={`w-20 rounded-[var(--radius-control)] border px-2 py-1 text-[14px] font-normal ${
                            chunkSizeError
                              ? 'border-failed bg-danger-bg'
                              : 'border-border-strong bg-card'
                          } disabled:bg-surface-sub disabled:text-text-muted`}
                        />
                        <span className="text-[12px] font-normal text-text-muted">Mi</span>
                      </span>
                    )}
                    {!enabled && declined.includes(candidate.key) && (
                      <span className="text-[12px] font-normal text-text-muted">（已关闭）</span>
                    )}
                  </span>
                  {chunkSizeError && !readonly && (
                    <span className="mt-1 block text-[12px] font-normal leading-5 text-failed">{chunkSizeError}</span>
                  )}
                  {candidate.description && (
                    <span className="mt-1 block text-[12px] font-normal leading-5 text-text-muted">{candidate.description}</span>
                  )}
                </span>
              </div>
            )
          }
          return (
            <label key={candidate.key} className="flex items-start gap-2 text-[14px] font-medium text-text-sub">
              <input
                type="checkbox"
                checked={enabled}
                disabled={readonly || !onToggle}
                onChange={(e) => onToggle?.(candidate.key, e.target.checked)}
                className="mt-0.5 h-4 w-4 rounded-[var(--radius-control)] border-text-hint disabled:opacity-60"
              />
              <span className="min-w-0">
                {candidate.label}
                <code className="ml-1.5 rounded-[var(--radius-control)] bg-surface-sub px-1 text-[12px] font-normal text-text-muted">
                  {candidate.key} = {enabled ? params[candidate.key] : candidate.value}
                </code>
                {/* 「已关闭」只标出操作员明确拒绝过的项。未勾选还有另一种原因：
                    该远端创建于这个功能之前，从没写入过这个键——把它也说成
                    「已关闭」会凭空捏造一个用户从未做过的决定。 */}
                {!enabled && declined.includes(candidate.key) && (
                  <span className="ml-1.5 text-[12px] font-normal text-text-muted">（已关闭）</span>
                )}
                {candidate.description && (
                  <span className="mt-1 block text-[12px] font-normal leading-5 text-text-muted">{candidate.description}</span>
                )}
              </span>
            </label>
          )
        })}
      </div>
    </div>
  )
}

function Field({ label, value, onChange, placeholder, password, required, hint }: {
  label: string
  value: string
  onChange: (v: string) => void
  placeholder?: string
  password?: boolean
  required?: boolean
  hint?: string
}) {
  return (
    <label className="block w-full text-[14px] font-medium text-text-sub">
      {label}{required ? <span className="text-failed">*</span> : null}
      <input type={password ? 'password' : 'text'} value={value} onChange={(e) => onChange(e.target.value)} placeholder={placeholder} className="mt-1 w-full rounded-[var(--radius-control)] border border-border-strong px-2 py-1.5 text-[15px]" />
      {hint && <span className="mt-1 block text-[12px] leading-5 text-text-muted">{hint}</span>}
    </label>
  )
}
