import { useEffect, useRef, useState } from 'react'

const TOPIC = '_messages._chatter'
const AI_REPLY_INTERVAL = 30000
const MODEL_ID = 'SmolLM2-360M-Instruct-q4f16_1-MLC'

function ChatApp() {
  const [messages, setMessages] = useState([])
  const [draft, setDraft] = useState('')
  const [status, setStatus] = useState('Starting')
  const [aiStatus, setAiStatus] = useState('Loading model')
  const [networkStats, setNetworkStats] = useState({
    relayAddresses: 0,
    peers: 0,
    topicPeers: 0,
  })
  const [error, setError] = useState('')
  const [ready, setReady] = useState(false)
  const [peerId, setPeerId] = useState('')
  const [showScrollButton, setShowScrollButton] = useState(false)
  const messagesRef = useRef(null)
  const isAtBottomRef = useRef(true)
  const messageHistoryRef = useRef([])
  const workerRef = useRef(null)
  const messageSequenceRef = useRef(0)
  const peerIdRef = useRef('')
  const pendingPublishesRef = useRef(new Map())

  const appendMessage = (message) => {
    const history = [...messageHistoryRef.current, message]
    messageHistoryRef.current = history
    setMessages(history)
  }

  const updateMessageScrollState = () => {
    const element = messagesRef.current
    if (element == null) {
      return
    }

    const atBottom =
      element.scrollHeight - element.scrollTop - element.clientHeight <= 32
    isAtBottomRef.current = atBottom
    setShowScrollButton(!atBottom)
  }

  const scrollToLatestMessage = () => {
    const element = messagesRef.current
    if (element == null) {
      return
    }

    isAtBottomRef.current = true
    setShowScrollButton(false)
    element.scrollTo({ top: element.scrollHeight, behavior: 'smooth' })
  }

  const publish = (text, aiGenerated = false) =>
    new Promise((resolve, reject) => {
      const worker = workerRef.current
      if (worker == null) {
        reject(new Error('The network worker is unavailable'))
        return
      }

      const requestId = `${Date.now()}-${++messageSequenceRef.current}`
      pendingPublishesRef.current.set(requestId, { resolve, reject })
      worker.postMessage({ type: 'publish', requestId, text, aiGenerated })
    })

  useEffect(() => {
    let disposed = false
    let aiEngine
    let aiReplyRunning = false
    let aiUnavailable = false
    let lastAiMessageSentAt = 0
    const pendingAiConversations = []
    const pendingPublishes = pendingPublishesRef.current
    const worker = new Worker(new URL('./network-worker.js', import.meta.url), {
      type: 'module',
    })
    workerRef.current = worker

    const waitForAiReplyWindow = async () => {
      while (!disposed) {
        const remaining = AI_REPLY_INTERVAL - (Date.now() - lastAiMessageSentAt)
        if (remaining <= 0) {
          return true
        }

        await new Promise((resolve) =>
          setTimeout(resolve, Math.min(remaining, 1000)),
        )
      }

      return false
    }

    let processAiQueue
    processAiQueue = async () => {
      if (aiEngine == null || aiReplyRunning || disposed) {
        return
      }

      aiReplyRunning = true
      try {
        while (pendingAiConversations.length > 0 && !disposed) {
          const conversation = pendingAiConversations.shift()
          const history = conversation.map((message) => {
            if (message.isAiGenerated) {
              return { role: 'assistant', content: message.text }
            }

            const speaker =
              message.sender === peerIdRef.current ? 'You' : 'Peer'
            return {
              role: 'user',
              content: `${speaker}: ${message.text.slice(-200)}`,
            }
          })

          try {
            if (!(await waitForAiReplyWindow())) {
              break
            }

            const completion = await aiEngine.chat.completions.create({
              messages: [
                {
                  role: 'system',
                  content:
                    'You are a helpful participant in a peer-to-peer chat. Reply briefly and naturally to the conversation.',
                },
                ...history,
              ],
              max_tokens: 120,
              temperature: 0.7,
            })
            const response = completion.choices[0]?.message?.content?.trim()
            if (!response || disposed) {
              continue
            }

            const timestamp = await publish(response, true)
            lastAiMessageSentAt = timestamp
            appendMessage({
              id: `${peerIdRef.current}-${timestamp}-${Math.random()}`,
              sender: peerIdRef.current,
              text: response,
              timestamp,
              isAiGenerated: false,
            })
          } catch (generationError) {
            if (!disposed) {
              console.error('Unable to generate or publish an AI reply', generationError)
              setError(
                generationError instanceof Error
                  ? generationError.message
                  : String(generationError),
              )
            }
          }
        }
      } finally {
        aiReplyRunning = false
      }
    }

    worker.addEventListener('message', (event) => {
      const message = event.data
      if (message.type === 'status') {
        setStatus(message.status)
      } else if (message.type === 'ready') {
        peerIdRef.current = message.peerId
        setPeerId(message.peerId)
        setReady(true)
      } else if (message.type === 'stats') {
        setNetworkStats(message.stats)
      } else if (message.type === 'error') {
        setError(message.error)
      } else if (message.type === 'message') {
        const { sender, text, timestamp, isAiGenerated } = message.message
        appendMessage({
          id: `${sender}-${timestamp}-${Math.random()}`,
          sender,
          text,
          timestamp,
          isAiGenerated,
        })
        if (!aiUnavailable) {
          pendingAiConversations.push(messageHistoryRef.current.slice(-8))
          void processAiQueue()
        }
      } else if (message.type === 'publish-result') {
        const pending = pendingPublishes.get(message.requestId)
        if (pending == null) {
          return
        }
        pendingPublishes.delete(message.requestId)
        if (message.error) {
          pending.reject(new Error(message.error))
        } else {
          pending.resolve(message.timestamp)
        }
      }
    })

    worker.addEventListener('error', (workerError) => {
      if (!disposed) {
        setStatus('Disconnected')
        setError(workerError.message || 'The network worker failed')
        for (const pending of pendingPublishes.values()) {
          pending.reject(new Error(workerError.message || 'The network worker failed'))
        }
        pendingPublishes.clear()
      }
    })

    const initializeModel = async () => {
      try {
        const { CreateMLCEngine } = await import('@mlc-ai/web-llm')
        const engine = await CreateMLCEngine(MODEL_ID, {
          initProgressCallback: ({ progress }) => {
            if (!disposed) {
              setAiStatus(`Loading model ${Math.round(progress * 100)}%`)
            }
          },
        })

        if (disposed) {
          await engine.unload()
          return
        }

        aiEngine = engine
        setAiStatus('Ready')
        void processAiQueue()
      } catch (modelError) {
        if (!disposed) {
          console.error('Unable to initialize the AI model', modelError)
          aiUnavailable = true
          pendingAiConversations.length = 0
          setAiStatus('Unavailable')
          setError(
            `AI model unavailable: ${
              modelError instanceof Error ? modelError.message : String(modelError)
            }`,
          )
        }
      }
    }

    void initializeModel()

    return () => {
      disposed = true
      pendingAiConversations.length = 0
      workerRef.current = null
      worker.postMessage({ type: 'stop' })
      for (const pending of pendingPublishes.values()) {
        pending.reject(new Error('The chat was closed before publishing completed'))
      }
      pendingPublishes.clear()
      if (aiEngine != null) {
        void aiEngine.unload().catch((unloadError) => {
          console.error('Unable to unload the AI model', unloadError)
        })
      }
    }
  }, [])

  useEffect(() => {
    const messagesElement = messagesRef.current
    if (messagesElement != null && isAtBottomRef.current) {
      messagesElement.scrollTop = messagesElement.scrollHeight
    }
    updateMessageScrollState()
  }, [messages])

  const sendMessage = async (event) => {
    event.preventDefault()
    const text = draft.trim()
    const worker = workerRef.current

    if (!text || worker == null || !ready) {
      return
    }

    try {
      const timestamp = await publish(text)
      appendMessage({
        id: `${peerId}-${timestamp}-${Math.random()}`,
        sender: peerId,
        text,
        timestamp,
      })
      setDraft('')
      setError('')
    } catch (publishError) {
      setError(
        publishError instanceof Error ? publishError.message : String(publishError),
      )
    }
  }

  return (
    <main className="chat">
      <header className="chat-header">
        <div>
          <p className="eyebrow">Peer-to-peer room</p>
          <h1>Chatter</h1>
          <p className="topic">Topic: {TOPIC}</p>
        </div>
        <div className="connection-status">
          <p className={`connection connection-${status.toLowerCase()}`}>
            <span aria-hidden="true" />
            {status}
          </p>
          <p className="network-stats" aria-label="Network status">
            <span title="Reachable circuit relay addresses for this node">
              {networkStats.relayAddresses} relay addresses
            </span>
            <span title="Connected peers">{networkStats.peers} peers</span>
            <span title={`Peers subscribed to ${TOPIC}`}>
              {networkStats.topicPeers} topic peers
            </span>
            <span title="Local WebLLM model status">AI: {aiStatus}</span>
          </p>
        </div>
      </header>

      <div className="messages-container">
        <section
          className="messages"
          ref={messagesRef}
          onScroll={updateMessageScrollState}
          aria-label="Messages"
          aria-live="polite"
        >
          {messages.length === 0 ? (
            <p className="empty-state">No messages yet. Start the conversation.</p>
          ) : (
            messages.map((message) => (
              <article
                className={`message ${
                  message.sender === peerId ? 'message-own' : ''
                }`}
                key={message.id}
              >
                <div className="message-meta">
                  <span>
                    {message.sender === peerId
                      ? message.isAiGenerated
                        ? 'You (AI)'
                        : 'You'
                      : `${message.sender.slice(0, 12)}…${
                          message.isAiGenerated ? ' (AI)' : ''
                        }`}
                  </span>
                  <time dateTime={new Date(message.timestamp).toISOString()}>
                    {new Date(message.timestamp).toLocaleTimeString()}
                  </time>
                </div>
                <p>{message.text}</p>
              </article>
            ))
          )}
        </section>
        {showScrollButton && (
          <button
            type="button"
            className="scroll-to-latest"
            onClick={scrollToLatestMessage}
          >
            Scroll to latest
          </button>
        )}
      </div>

      <form className="composer" onSubmit={sendMessage}>
        <label className="visually-hidden" htmlFor="message">
          Write a message
        </label>
        <input
          id="message"
          value={draft}
          onChange={(event) => setDraft(event.target.value)}
          placeholder="Write a message…"
          autoComplete="off"
          disabled={!ready}
        />
        <button type="submit" disabled={!ready || !draft.trim()}>
          Send
        </button>
      </form>

      <p className="status-message" role="status">
        {error}
      </p>
    </main>
  )
}

export default ChatApp
