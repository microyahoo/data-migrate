import type { ReactNode } from 'react'
import brand from '@/brand.svg'

function Icon({ children }: { children: ReactNode }) {
  return (
    <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor"
      strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      {children}
    </svg>
  )
}

export const BrandMark = () => <img src={brand} width={32} height={32} alt="" />

export const MenuIcon = () => (
  <Icon>
    <rect x="2.5" y="4" width="19" height="16" rx="3" />
    <path fill="currentColor" opacity=".2" d="M5 4h4v16H5a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2Z" />
    <path d="M9 4v16m7-10-2 2 2 2" />
  </Icon>
)

export const OverviewIcon = () => (
  <Icon>
    <path fill="currentColor" fillOpacity=".18" d="M4 19a10 10 0 1 1 16 0Z" />
    <path d="M5 13h1m12 0h1M7 8l.7.7M12 6v1m0 8 4-6" />
    <circle cx="12" cy="15" r="1.4" fill="currentColor" />
  </Icon>
)

export const SyncIcon = () => (
  <Icon>
    <circle cx="12" cy="12" r="6" fill="currentColor" opacity=".16" stroke="none" />
    <path d="M3 10a9.2 9.2 0 0 1 16.8-3L21 9m0-5v5h-5m5 5a9.2 9.2 0 0 1-16.8 3L3 15m0 5v-5h5" />
  </Icon>
)

export const LandingIcon = () => (
  <Icon>
    <path d="M4 9v9a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V9" fill="currentColor" fillOpacity=".16" />
    <rect x="2.5" y="4" width="19" height="5" rx="1.5" />
    <path d="M10 13h4" />
  </Icon>
)

export const WarmupIcon = () => (
  <Icon>
    <path fill="currentColor" fillOpacity=".18" d="M11 2c.6 5-3 6-2 10-2-1-2.5-2.5-2.5-4C1 15 6 22 12 22c8 0 11-10 4-15 .5 2-.3 3-1 3 0-4-2-6-4-8Z" />
    <path fill="currentColor" stroke="none" d="M12 13c0 2-3 3-3 5a3 3 0 0 0 6 0c0-2-1-3-3-5Z" />
  </Icon>
)

export const InsightIcon = () => (
  <Icon>
    <path fill="currentColor" fillOpacity=".16" d="M10 3a9 9 0 1 0 11 11H10Z" />
    <path fill="currentColor" stroke="none" d="M13 2a9 9 0 0 1 9 9h-9Z" />
  </Icon>
)

export const WorkerIcon = () => (
  <Icon>
    <rect x="5" y="5" width="14" height="14" rx="3" fill="currentColor" fillOpacity=".16" />
    <rect x="9" y="9" width="6" height="6" rx="1" />
    <path d="M9 2v3m6-3v3M9 19v3m6-3v3M2 9h3m-3 6h3m14-6h3m-3 6h3" />
  </Icon>
)

export const RemoteIcon = () => (
  <Icon>
    <path fill="currentColor" fillOpacity=".16" d="M6 19a4.5 4.5 0 0 1-.7-9A7 7 0 0 1 19 9a5 5 0 0 1-1 10Z" />
    <path d="M9 14h6" />
  </Icon>
)

export const RegionIcon = () => (
  <Icon>
    <path fill="currentColor" fillOpacity=".16" d="M20 10c0 5-8 12-8 12S4 15 4 10a8 8 0 1 1 16 0Z" />
    <circle cx="12" cy="10" r="3" />
  </Icon>
)

export const PoolIcon = () => (
  <Icon>
    <path fill="currentColor" fillOpacity=".2" d="m12 2 10 5-10 5L2 7Z" />
    <path d="m2 12 10 5 10-5M2 17l10 5 10-5" />
  </Icon>
)

export const MonitoringIcon = () => (
  <Icon>
    <rect x="2" y="3" width="20" height="15" rx="3" fill="currentColor" fillOpacity=".14" />
    <path d="M5 11h3l2-4 3 7 2-4h4m-7 8v3m-4 0h8" />
  </Icon>
)
