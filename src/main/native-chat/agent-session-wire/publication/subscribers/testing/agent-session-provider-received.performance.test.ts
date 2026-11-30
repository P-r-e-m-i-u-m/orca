import { join } from 'node:path'
import { expect, it, vi } from 'vitest'
import type { SDKUserMessage } from '@anthropic-ai/claude-agent-sdk'
import type { AgentSessionSubscribeEvent } from '../../../../../../shared/agent-session/agent-session-wire'
import { claudeProviderHandle } from '../../../../../../shared/agent-session/lifecycle/provider-handles/agent-session-provider-handle-encoding'
import { validProviderReceived } from '../../../../../../shared/agent-session/view/live-read/agent-session-provider-received'
import { AGENT_JOURNAL_THREAD_SCOPE } from '../../../../../../shared/agent-session/journal/agent-session-journal-types'
import type { ClaudeSession } from '../../../../../claude/structured/claude-structured-session-state'
import {
  dispatchClaudeTurn,
  retireClaudeDispatchWaiters
} from '../../../../../claude/structured/dispatch/claude-structured-dispatch'
import { resolveClaudeReplayTurn } from '../../../../../claude/structured/turns/claude-replay-turn-resolution'
import {
  claudeUnwrittenUserMessageError,
  createClaudeUserMessageQueue
} from '../../../../../claude/sdk-transport/claude-agent-sdk-user-message-queue'
import {
  sendRelayedInput,
  type RelayState
} from '../../../../../provider-relay/relayed-provider-input'
import { startCodexTurn } from '../../../../../codex/structured/turns/codex-structured-turn-start'
import { createCodexDispatchEchoes } from '../../../../../codex/structured/turns/codex-structured-dispatch-echo'
import { CodexAppServerRequestError } from '../../../../../codex/app-server/codex-app-server-request-error'
import type { CodexAppServerConnection } from '../../../../../codex/app-server/codex-app-server-connection-types'
import { AgentSessionSubscribers } from '../structured-agent-session-subscribers'
import {
  AgentSessionProviderReceipts,
  decorateProviderReceived
} from '../agent-session-provider-received'
import type { Subscriber } from '../agent-session-subscribe-input'
import {
  fixture,
  journals,
  SESSION
} from './structured-agent-session-subscriber-contract.test-fixture'

const body = {
  kind: 'message' as const,
  role: 'user' as const,
  blocks: [{ type: 'text' as const, text: 'go' }]
}
const cursor = { epoch: 'epoch', sequence: 17 }
const attempt = (at: typeof cursor, current = () => true) => ({ cursor: at, fence: 1, current })
const send = { body, clientMessageId: 'send', fence: 1 }
const fault = () => {
  throw Error('injected receipt failure')
}
const hint = (event: AgentSessionSubscribeEvent) =>
  'providerReceived' in event ? event.providerReceived : undefined

it.each([64, 256])('bounds receipt visits and wire bytes at cap %i', (cap) => {
  for (const windows of [0, 1, 3]) {
    let visits = 0
    const receipts = new AgentSessionProviderReceipts(() => void visits++)
    const readers = Array.from({ length: windows }, (_, i): Subscriber => ({
      id: String(i),
      sessionId: SESSION,
      cursor,
      fence: 1,
      providerReceivedCap: cap,
      boundedFrames: false,
      emit: () => {}
    }))
    readers.forEach((reader) => receipts.join(reader))
    for (const unrelated of [4096, 40960]) {
      for (let i = 0; i < unrelated; i++) {
        receipts.arm(`other-${i}`, 'first', attempt(cursor))?.()
      }
      expect(visits).toBe(0)
    }
    const full = Array.from({ length: cap }, (_, i) => Number.MAX_SAFE_INTEGER - i)
    for (const sequence of full) {
      const proof = receipts.arm(SESSION, String(sequence), attempt({ ...cursor, sequence }))
      proof?.()
      proof?.()
    }
    expect(visits).toBe(windows * cap)
    for (const reader of readers) {
      const delta = receipts.read(reader, cursor, 1, 'add')
      expect(delta).toEqual({ add: full })
      expect(receipts.read(reader, cursor, 1, 'add')).toBeUndefined()
      expect(receipts.read(reader, cursor, 1, 'full')).toEqual({ full })
      receipts.leave(reader)
    }
    expect(receipts.hasReaders(SESSION)).toBe(false)
    const delta = { add: full.slice(1), remove: full.slice(0, 1) }
    expect(validProviderReceived(delta, cap)).toBe(true)
    expect(validProviderReceived({ ...delta, remove: [1, 2] }, cap)).toBe(false)
    for (const bad of [0, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
      expect(validProviderReceived({ add: [1, bad] }, cap)).toBe(false)
    }
    expect(JSON.stringify({ providerReceived: delta }).length).toBeLessThanOrEqual(
      cap === 64 ? 1129 : 4393
    )
  }
})

it('restates current facts in stream order through faults, replacement and last close', async () => {
  const journal = await journals.open({
    identity: {
      sessionId: SESSION,
      workspaceId: 'w',
      hostId: 'local',
      agent: 'claude',
      providerHandle: claudeProviderHandle('provider', null)
    },
    stateDirectory: join(fixture.root, SESSION),
    now: () => 42
  })
  let failAdmission = false
  const subscribers = new AgentSessionSubscribers({ now: () => (failAdmission ? fault() : 42) })
  const receipts = subscribers.providerReceipts
  journal.observeCommits(({ publication }) => {
    if (publication) receipts.committed(SESSION, publication)
  })
  let failPost = true
  const open = async (id: string, resume = false) => {
    const events: AgentSessionSubscribeEvent[] = []
    const post = (event: AgentSessionSubscribeEvent) => void events.push(event)
    let restate = () => {}
    const close = subscribers.open({
      id,
      sessionId: SESSION,
      journal,
      fence: 1,
      providerReceivedCap: 64,
      ...(resume ? { cursor: journal.cursor() } : {}),
      postProviderReceived: (event) => {
        if (failPost) throw Error('post')
        events.push(event)
      },
      onLiveTextShown: (set) => (restate = () => set(false, true)),
      emit: (event, read) =>
        post(
          read ? decorateProviderReceived(event, id === 'first' && failPost ? fault : read) : event
        )
    })
    await vi.waitFor(() => expect(events.length).toBeGreaterThan(0))
    return { close, events, restate: () => restate() }
  }
  const first = await open('first')
  expect(first.events[0]).toMatchObject({ type: 'snapshot' })
  expect(first.events[0] && hint(first.events[0])).toBeUndefined()
  const prepare = () => journal.prepareHandover({ ...send, turnScope: AGENT_JOURNAL_THREAD_SCOPE })
  const arm = (current?: () => boolean) =>
    receipts.arm(SESSION, send.clientMessageId, attempt(journal.cursor(), current))
  await journal.appendSubmission({ ...send, payloadFingerprint: 'payload', handoverRecorded: true })
  await prepare()
  const h1 = journal.cursor().sequence
  const superseded = arm()
  await prepare()
  const h2 = journal.cursor().sequence
  expect(h2).toBe(h1 + 1)
  superseded?.()
  const proof = arm()
  proof?.()
  await new Promise<void>((resolve) => setImmediate(resolve))
  expect(first.events.map(hint).filter(Boolean)).toEqual([])
  failPost = false
  const second = await open('second', true)
  await vi.waitFor(() => expect(second.events.map(hint)).toContainEqual({ full: [h2] }))
  const replacement = await open('second')
  second.close()
  expect(replacement.events.map(hint)).toContainEqual({ full: [h2] })
  failAdmission = true
  replacement.restate()
  failAdmission = false
  replacement.restate()
  receipts.committed(SESSION, { resetPrompts: true, items: [], cards: [], receipts: [] })
  await vi.waitFor(() => expect(replacement.events.map(hint)).toContainEqual({ full: [] }))
  await journal.resolveDispatch({ clientMessageId: 'send', state: 'unknown', fence: 1 })
  subscribers.snapshot(SESSION, journal, 1)
  await vi.waitFor(() => expect(first.events.map(hint)).toContainEqual({ full: [] }))
  first.close()
  replacement.close()
  proof?.()
  expect(receipts.hasReaders(SESSION)).toBe(false)
  expect((await open('sole')).events.map(hint)).toContainEqual({ full: [] })
})

it('keeps a Claude UUID veto after a yielded write loses its reply and the reattach retry is refused', async () => {
  const queue = createClaudeUserMessageQueue()
  const accepted = Promise.withResolvers<void>()
  const reply = Promise.withResolvers<never>()
  const attach = Promise.withResolvers<void>()
  const takeover = new Error('Relay not attached to this client')
  let state: RelayState = 'reattaching'
  const write = vi.fn<() => Promise<never>>().mockRejectedValue(takeover)
  write.mockImplementationOnce(() => {
    accepted.resolve()
    return reply.promise
  })
  const relay = {
    state: () => state,
    ready: async () => {},
    reattached: () => attach.promise,
    write
  }
  const pump = queue.writeEach(
    () => sendRelayedInput(relay, 'frame'),
    (error) => error === takeover
  )
  const drained = pump.catch((error: unknown) => error)
  const session = (send: unknown, kept: boolean): ClaudeSession =>
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: this fixture supplies dispatch state and the queue-backed transport.
    ({
      dispatchWaiters: [],
      retiredDispatchWaiters: [],
      dispatchSequence: 0,
      providerSessionId: 'provider',
      connection: { send, close: async () => true, ...(kept ? { kept: {} } : {}) }
    }) as unknown as ClaudeSession
  const prior = session(
    (frame: SDKUserMessage, authorize: () => Promise<void>) => queue.push(frame, authorize),
    true
  )
  const received = vi.fn()
  const providerReceipt = { claudeUuidUsed: false, arm: () => received }
  const input = { body, sentUuid: 'same', providerReceipt }
  const dispatch = dispatchClaudeTurn(prior, input, async () => ({ steers: false }))
  const replaced = expect(dispatch).rejects.toMatchObject({ reason: 'replaced' })
  await accepted.promise
  reply.reject(new Error('lost reply'))
  state = 'attached'
  attach.resolve()
  await replaced
  expect(await drained).toBe(takeover)
  expect(write).toHaveBeenCalledTimes(2)
  const successor = session(async () => {}, false)
  await dispatchClaudeTurn(successor, input)
  const frame = { type: 'command_lifecycle', command_uuid: 'same', state: 'queued' }
  resolveClaudeReplayTurn(successor, frame, undefined, successor)
  expect(received).not.toHaveBeenCalled()
  const failed = claudeUnwrittenUserMessageError(takeover)
  const next = {
    ...input,
    sentUuid: 'fresh',
    providerReceipt: { ...providerReceipt, claudeUuidUsed: false }
  }
  const unwritten = session(() => Promise.reject(failed), true)
  await expect(dispatchClaudeTurn(unwritten, next)).rejects.toMatchObject({ reason: 'replaced' })
  await dispatchClaudeTurn(successor, next)
  const fresh = { ...frame, command_uuid: 'fresh' }
  resolveClaudeReplayTurn(successor, fresh, undefined, prior)
  expect(received).not.toHaveBeenCalled()
  resolveClaudeReplayTurn(successor, fresh, undefined, successor)
  retireClaudeDispatchWaiters(successor)
  resolveClaudeReplayTurn(successor, fresh, undefined, successor)
  expect(received).toHaveBeenCalledTimes(1)
})

it.each([{ turn: { id: 'fresh' } }, {}])(
  'requires a named Codex reply after a steer refusal %#',
  async (reply) => {
    let sequence = 17
    const received: number[] = []
    const request: CodexAppServerConnection['request'] = async (method, _, options) => {
      if (method === 'turn/steer') {
        options?.onReply?.(undefined)
        throw new CodexAppServerRequestError(method, -1, 'declined')
      }
      options?.onReply?.(reply)
      return reply
    }
    await startCodexTurn(
      {
        threadId: 'thread',
        activeTurnIds: new Set(['running']),
        options: new Map(),
        dispatchEchoes: createCodexDispatchEchoes(),
        turnOpenWaits: { wait: async () => {} },
        connection: { request }
      },
      {
        clientMessageId: 'send',
        body,
        requestedAt: 42,
        admitFreshInput: async (enqueue, _, kind) => {
          if (kind !== 'steer') sequence++
          return enqueue('ask', false)
        },
        providerReceipt: {
          claudeUuidUsed: false,
          arm: () => {
            const captured = sequence
            return () => void received.push(captured)
          }
        }
      }
    )
    expect(received).toEqual('turn' in reply ? [18] : [])
  }
)
