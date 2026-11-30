// @vitest-environment happy-dom
import { act, renderHook } from '@testing-library/react'
import { expect, it, vi } from 'vitest'
import type {
  AgentSessionProviderReceived,
  AgentSessionSubscribeEvent
} from '../../../../../../../shared/agent-session/agent-session-wire'
import { startStructuredAgentSessionLiveRead } from '../../../../../../../shared/agent-session/view/live-read/structured-agent-session-live-read'
import {
  createStructuredProviderReceipts,
  StructuredProviderReceivedContext,
  useStructuredProviderReceived
} from './structured-agent-session-provider-received'

const cursor = { epoch: 'live', sequence: 12 }
const batch = { cursor, submissions: [], items: [], removedItemIds: [] }
const checkpoint = { type: 'batch' as const, sessionId: 'chat', fence: 1, batch }

it.each([4096, 40960])('wakes only the receipt key among %i other keys', (count) => {
  let push = (_event: AgentSessionSubscribeEvent): void => {}
  const restate = vi.fn()
  const transcript = vi.fn()
  const unrelated = vi.fn()
  const received = createStructuredProviderReceipts((id) => reader.heldTerminal(id), restate)
  const reader = startStructuredAgentSessionLiveRead({
    sessionId: 'chat',
    applyEvent: transcript,
    providerReceived: (event) => received.apply(event.providerReceived),
    clearProviderReceived: received.clear,
    applyError: () => {},
    getCursor: () => cursor,
    onContactLost: () => {},
    onHistoryReadInvalidated: () => {},
    subscribeRetryNow: () => () => {},
    readCurrentRequests: vi.fn(),
    subscribe: async (_, onEvent) => {
      push = onEvent
      return { unsubscribe: () => {} }
    }
  })
  const receipt = (providerReceived: AgentSessionProviderReceived) =>
    push({ ...checkpoint, providerReceived })
  push(checkpoint)
  const stop = Array.from({ length: count }, (_, index) =>
    received.subscribe(index + 100, unrelated)
  )
  const label = vi.fn((value: string | undefined) => value)
  const mount = () =>
    renderHook(() => label(useStructuredProviderReceived('orca:send', 11)), {
      wrapper: ({ children }) => (
        <StructuredProviderReceivedContext.Provider value={received}>
          {children}
        </StructuredProviderReceivedContext.Provider>
      )
    })
  receipt({ full: [11] })
  expect(received.received(11, 'orca:send')).toBeUndefined()
  const detach = received.attach(64, 'Claude')
  receipt({ full: [11] })
  mount().unmount()
  const mounted = mount()
  expect(label.mock.calls).toEqual([['Claude'], ['Claude']])
  act(() => detach())
  expect(label).toHaveBeenLastCalledWith(undefined)
  const detachAgain = received.attach(64, 'Claude')
  expect(restate).toHaveBeenCalledTimes(2)
  act(() => receipt({ full: [11] }))
  expect(label).toHaveBeenLastCalledWith('Claude')
  const settled = {
    clientMessageId: 'send',
    fence: 1,
    payloadFingerprint: 'send',
    dispatchState: 'accepted' as const,
    providerItemId: 'claude:session:item',
    reason: null,
    submittedAt: 1,
    resolvedAt: 2
  }
  push({ ...checkpoint, batch: { ...batch, submissions: [settled] } })
  expect(received.received(11, 'orca:send')).toBeUndefined()
  act(() => receipt({ remove: [11] }))
  expect(transcript).toHaveBeenCalledTimes(1)
  expect(unrelated).not.toHaveBeenCalled()
  act(() => detachAgain())
  stop.forEach((dispose) => dispose())
  mounted.unmount()
  reader.dispose()
})
