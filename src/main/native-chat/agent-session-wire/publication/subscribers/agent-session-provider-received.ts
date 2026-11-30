import type {
  AgentSessionProviderReceived,
  AgentSessionSubscribeEvent
} from '../../../../../shared/agent-session/agent-session-wire'
import type { AgentJournalCursor } from '../../../../../shared/agent-session/journal/agent-session-journal-identity'
import type { JournalWriterPublication } from '../../../agent-session-journal/journal-writer-changes'
import type { Subscriber } from './agent-session-subscribe-input'

type Attempt = {
  cursor: AgentJournalCursor
  fence: number
  current: () => boolean
  received?: true
}
type Reader = { adds: Set<Attempt>; removes: Set<number> }
type Chat = { cap: number; readers: Map<Subscriber, Reader>; attempts: Map<string, Attempt> }

export function decorateProviderReceived(
  event: AgentSessionSubscribeEvent,
  read: () => AgentSessionProviderReceived | undefined
): AgentSessionSubscribeEvent {
  try {
    const providerReceived = read()
    if (providerReceived && (event.type === 'batch' || event.type === 'snapshot')) {
      return { ...event, providerReceived }
    }
  } catch {
    // Decoration failure happens before the encoded ordinary frame is handed off.
  }
  return event
}

export class AgentSessionProviderReceipts {
  private readonly chats = new Map<string, Chat>()

  constructor(private readonly changed: (subscriber: Subscriber) => void) {}

  hasReaders = (id: string): boolean => this.chats.has(id)

  join(subscriber: Subscriber): void {
    const { providerReceivedCap: cap, sessionId } = subscriber
    if (!cap) {
      return
    }
    const chat = this.chats.get(sessionId) ?? { cap, readers: new Map(), attempts: new Map() }
    chat.readers.set(subscriber, { adds: new Set(), removes: new Set() })
    this.chats.set(sessionId, chat)
  }

  leave(subscriber: Subscriber): void {
    const chat = this.chats.get(subscriber.sessionId)
    if (chat?.readers.delete(subscriber) && chat.readers.size === 0) {
      chat.attempts.clear()
      this.chats.delete(subscriber.sessionId)
    }
  }

  arm(id: string, key: string, attempt: Attempt): (() => void) | undefined {
    const chat = this.chats.get(id)
    if (!chat || (!chat.attempts.has(key) && chat.attempts.size >= chat.cap)) {
      return
    }
    chat.attempts.set(key, attempt)
    return () => {
      if (attempt.received || chat.attempts.get(key) !== attempt || !attempt.current()) {
        return
      }
      attempt.received = true
      for (const [subscriber, reader] of chat.readers) {
        reader.adds.add(attempt)
        try {
          this.changed(subscriber)
        } catch {
          reader.adds.delete(attempt)
        }
      }
    }
  }

  committed(id: string, change: JournalWriterPublication): void {
    const chat = this.chats.get(id)
    if (!chat) {
      return
    }
    const remove = (key: string): void => {
      const attempt = chat.attempts.get(key)
      chat.attempts.delete(key)
      if (!attempt?.received) {
        return
      }
      const sequence = attempt.cursor.sequence
      for (const reader of chat.readers.values()) {
        if (!reader.adds.delete(attempt) && reader.removes.size < chat.cap) {
          reader.removes.add(sequence)
        }
      }
    }
    if (change.resetPrompts) {
      chat.attempts.clear()
      for (const reader of chat.readers.values()) {
        reader.adds.clear()
        reader.removes.clear()
      }
    }
    change.promptDispatches?.forEach((row) => remove(row.clientMessageId))
    change.receipts.forEach((receipt) => remove(receipt.clientMessageId))
  }

  read(
    subscriber: Subscriber,
    cursor: AgentJournalCursor,
    fence: number,
    kind: 'full' | 'add' | 'remove'
  ): AgentSessionProviderReceived | undefined {
    const chat = this.chats.get(subscriber.sessionId)
    const reader = chat?.readers.get(subscriber)
    if (!reader || !chat) {
      return
    }
    if (kind === 'remove') {
      if (!reader.removes.size) {
        return
      }
      const remove = [...reader.removes]
      reader.removes.clear()
      return { remove }
    }
    const received: number[] = []
    for (const attempt of kind === 'full' ? chat.attempts.values() : reader.adds) {
      const { cursor: fact } = attempt
      if (
        attempt.received &&
        fact.epoch === cursor.epoch &&
        attempt.fence === fence &&
        attempt.current()
      ) {
        received.push(fact.sequence)
      }
    }
    reader.adds.clear()
    if (kind === 'full') {
      reader.removes.clear()
    }
    return kind === 'full' ? { full: received } : received.length ? { add: received } : undefined
  }

  decorate(subscriber: Subscriber, event: AgentSessionSubscribeEvent) {
    if (event.type === 'snapshot') {
      return this.read(subscriber, event.page.cursor, event.fence, 'full')
    }
    if (event.type === 'batch') {
      return this.read(subscriber, event.batch.cursor, event.fence ?? subscriber.fence, 'remove')
    }
  }
}
