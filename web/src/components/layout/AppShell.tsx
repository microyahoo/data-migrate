import type { ReactNode } from 'react'
import { SideNav } from './SideNav'
import { TopBar } from './TopBar'

export function AppShell({ children }: { children: ReactNode }) {
  return (
    <div className="flex h-screen w-screen overflow-hidden bg-transparent">
      <SideNav />
      <div className="flex min-w-0 flex-1 flex-col">
        <TopBar />
        <main className="dm-page-scroll relative flex-1 overflow-auto px-5 pb-10 pt-6 lg:px-8">{children}</main>
      </div>
    </div>
  )
}
