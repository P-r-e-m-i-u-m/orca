// @vitest-environment happy-dom
import { act, render } from '@testing-library/react'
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
const receipt = (providerReceived: AgentSessionProviderReceived): AgentSessionSubscribeEvent => ({
  type: 'batch',
  sessionId: 'chat',
  fence: 1,
  batch,
  providerReceived
})

it.each([4096, 40960])(
  'receipts only wake the matching label among %i unrelated keys',
  async (count) => {
    let push = (_event: AgentSessionSubscribeEvent): void => {}
    const restate = vi.fn()
    const transcript = vi.fn()
    const unrelated = vi.fn()
    const received = createStructuredProviderReceipts((id) => reader.heldTerminal(id), restate)
    const reader = startStructuredAgentSessionLiveRead({
      sessionId: 'chat',
      applyEvent: transcript,
      providerReceived: received.apply,
      clearProviderReceived: received.clear,
      applyError: () => {},
      getCursor: () => cursor,
      onContactLost: () => {},
      onHistoryReadInvalidated: () => {},
      subscribeRetryNow: () => () => {},
      readCurrentRequests: async () => {
        throw Error('no current requests')
      },
      subscribe: async (_, onEvent) => {
        push = onEvent
        return { unsubscribe: () => {} }
      }
    })
    const checkpoint = { type: 'batch' as const, sessionId: 'chat', fence: 1, batch }
    push(checkpoint)
    const stop = Array.from({ length: count }, (_, index) =>
      received.subscribe(index + 100, unrelated)
    )
    const label = vi.fn()
    const Row = () => {
      const value = useStructuredProviderReceived('orca:send', 11)
      label(value)
      return <span>{value ?? 'Sending'}</span>
    }
    const view = (mounted: boolean) => (
      <StructuredProviderReceivedContext.Provider value={received}>
        {mounted && <Row />}
      </StructuredProviderReceivedContext.Provider>
    )
    push(receipt({ full: [11] }))
    expect(received.received(11, 'orca:send')).toBeUndefined()
    const detach = received.attach(64, 'Claude')
    const mounted = render(view(false))
    const before = transcript.mock.calls.length
    push(receipt({ full: [11] }))
    mounted.rerender(view(true))
    expect(label).toHaveBeenLastCalledWith('Claude')
    mounted.rerender(view(false))
    mounted.rerender(view(true))
    expect(label).toHaveBeenLastCalledWith('Claude')
    expect(transcript).toHaveBeenCalledTimes(before)
    expect(unrelated).not.toHaveBeenCalled()
    act(() => detach())
    expect(label).toHaveBeenLastCalledWith(undefined)
    const detachAgain = received.attach(64, 'Claude')
    expect(restate).toHaveBeenCalledTimes(2)
    act(() => push(receipt({ full: [11] })))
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
    act(() => push(receipt({ remove: [11] })))
    expect(transcript).toHaveBeenCalledTimes(before)
    expect(unrelated).not.toHaveBeenCalled()
    act(() => detachAgain())
    stop.forEach((dispose) => dispose())
    mounted.unmount()
    reader.dispose()
  }
)
