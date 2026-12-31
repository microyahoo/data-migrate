import { create } from 'zustand'
import type { TaskProgress } from '@/api/events'

interface ProgressState {
  progress: Record<string, TaskProgress>
  setProgress: (progress: TaskProgress) => void
  clearProgress: (taskId: string) => void
}

export const useProgressStore = create<ProgressState>((set) => ({
  progress: {},
  setProgress(progress) {
    set((state) => ({
      progress: { ...state.progress, [progress.task_id]: progress },
    }))
  },
  clearProgress(taskId) {
    set((state) => {
      const next = { ...state.progress }
      delete next[taskId]
      return { progress: next }
    })
  },
}))
