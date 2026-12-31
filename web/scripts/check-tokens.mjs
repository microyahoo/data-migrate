#!/usr/bin/env node
/**
 * 禁止页面里出现裸十六进制色值。
 *
 * 背景：index.css 的 @theme 已经定义了完整的设计令牌，但 TaskDetailPage 里
 * 裸写了 31 处 #64748b、28 处 #94a3b8、27 处 #e2e8f0……同一层的文字在不同
 * 卡片里用了三种灰，这就是「看起来不够整体」的根因。想统一调一次品牌色要
 * 全局替换字符串。
 *
 * 这条检查的价值全在「长期」：没有它，打扫干净的页面三个月后又会长出新的
 * 裸色值。
 *
 * 例外：允许 `#fff` / `#000` 这类纯黑白，以及带 alpha 的 rgba() —— 它们不是
 * 品牌语义色，替换成令牌没有收益。
 */
import { readFileSync } from 'node:fs'
import { globSync } from 'node:fs'
import { relative } from 'node:path'

const ROOT = new URL('..', import.meta.url).pathname
const PATTERN = /#[0-9a-fA-F]{3,8}\b/g
const ALLOW = new Set(['#fff', '#ffffff', '#000', '#000000'])

const files = globSync('src/**/*.tsx', { cwd: ROOT }).filter(file => !file.endsWith('.test.tsx'))

let failures = 0
for (const file of files) {
  const body = readFileSync(new URL(`${file}`, `file://${ROOT}`), 'utf8')
  const lines = body.split('\n')
  lines.forEach((line, index) => {
    // 跳过注释行：说明性文字里出现色值是合理的（例如描述令牌本身）。
    const trimmed = line.trim()
    if (trimmed.startsWith('//') || trimmed.startsWith('*') || trimmed.startsWith('/*')) return
    for (const match of line.matchAll(PATTERN)) {
      if (ALLOW.has(match[0].toLowerCase())) continue
      failures += 1
      console.error(`${relative(ROOT, ROOT + file)}:${index + 1}: 裸色值 ${match[0]}，请改用 @theme 令牌`)
    }
  })
}

if (failures) {
  console.error(`共 ${failures} 处裸色值，请使用 @theme 令牌。`)
  process.exit(1)
}
console.log(`颜色检查通过，共检查 ${files.length} 个组件文件。`)
