import { execFileSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { JournalSqlDatabase } from '../../../../src/main/native-chat/agent-session-journal/database/journal-sql-database'

const source = process.argv[2]
if (!source) throw new Error('usage: chat-db-upgrade-open-gate.ts <source-domain-db>')

const copy = mkdtempSync(join(tmpdir(), 'pr-54125-upgrade-'))
const target = join(copy, 'agent-session-domain.db')
try {
  execFileSync('cp', ['--reflink=always', source, target], { stdio: 'inherit' })
  const reader = new DatabaseSync(target, { readOnly: true })
  const row = reader.prepare('SELECT session_id FROM journal_chat_state LIMIT 1').get() as {
    session_id: string
  }
  reader.close()
  const openedAt = performance.now()
  const database = await JournalSqlDatabase.open(copy, {
    writerPath: join(process.cwd(), 'out/main/journal-sql-worker-entry.js'),
    readerPath: join(process.cwd(), 'out/main/journal-sql-reader-entry.js'),
    onMaintenanceError: (error) => { throw error }
  })
  const mainFreeMs = performance.now() - openedAt
  const slices: Record<string, number[]> = {}
  database.writer.onTiming = (_roundTripMs, timing) => {
    if (timing?.op.startsWith('maintenance:')) (slices[timing.op] ??= []).push(timing.runMs)
  }
  const maintenance = (database as unknown as { maintenance: any }).maintenance
  async function drain() {
    while (!maintenance.storedOutput.done) await maintenance.storedOutput.tick(maintenance)
    while (!maintenance.derivedJsonCleanup.done) {
      await maintenance.derivedJsonCleanup.tick((page: unknown, limit: number) => maintenance.pages(page, limit))
    }
  }
  const backgroundStarted = performance.now()
  const background = drain()
  const chatStarted = performance.now()
  await database.openSession({
    sessionId: row.session_id,
    workspaceId: 'upgrade-open-gate',
    hostId: 'upgrade-open-gate',
    agent: 'claude',
    providerHandle: null
  })
  const chatOpenMs = performance.now() - chatStarted
  await background
  const summarize = (operation: string) => {
    const values = (slices[operation] ?? []).sort((a, b) => a - b)
    return {
      slices: values.length,
      maxMs: Math.max(0, ...values),
      p95Ms: values.length === 0 ? 0 : values[Math.floor((values.length - 1) * 0.95)]
    }
  }
  console.log(
    JSON.stringify({
      mainFreeMs,
      chatOpenMs,
      backgroundTotalMs: performance.now() - backgroundStarted,
      stored: summarize('maintenance:stored-output-compaction'),
      derived: summarize('maintenance:derived-json-cleanup')
    })
  )
  await database.close()
} finally {
  rmSync(copy, { recursive: true, force: true })
}
