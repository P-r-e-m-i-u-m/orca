import type {
  AgentSessionProviderReceived,
  AgentSessionSubscribeEvent
} from '../../agent-session-wire'

export function providerReceivedCap(agent: string): number {
  return agent === 'claude' ? 64 : agent === 'codex' ? 256 : 0
}

export function validProviderReceived(hint: AgentSessionProviderReceived, cap: number): boolean {
  if (!hint || typeof hint !== 'object') {
    return false
  }
  const valid = (items: number[]): boolean =>
    Array.isArray(items) &&
    items.length <= cap &&
    !Array.from(items).some((item) => !Number.isSafeInteger(item) || item <= 0)
  if ('full' in hint) {
    return Object.keys(hint).length === 1 && valid(hint.full)
  }
  const { add, remove } = hint
  return (
    (add !== undefined || remove !== undefined) &&
    Object.keys(hint).every((key) => key === 'add' || key === 'remove') &&
    (add === undefined || valid(add)) &&
    (remove === undefined || valid(remove)) &&
    (add?.length ?? 0) + (remove?.length ?? 0) <= cap
  )
}

export function isProviderReceivedOnly(event: AgentSessionSubscribeEvent): boolean {
  return (
    event.type === 'batch' &&
    'providerReceived' in event &&
    !(
      event.providerReceived &&
      typeof event.providerReceived === 'object' &&
      'remove' in event.providerReceived
    ) &&
    Object.keys(event).length === 5 &&
    event.batch.items.length === 0 &&
    event.batch.submissions.length === 0 &&
    event.batch.removedItemIds.length === 0
  )
}
