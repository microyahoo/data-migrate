export function PlaceholderPage({ title }: { title: string }) {
  return (
    <div className="rounded-[var(--radius-card)] border border-border bg-card p-6">
      <h1 className="font-serif text-[18px] font-semibold text-text">{title}</h1>
      <p className="mt-2 text-sm text-text-muted">页面迁移中，功能将在后续 Phase 完成。</p>
    </div>
  )
}
