import { useCallback, useEffect, useRef, useState } from 'react'
import './App.css'

const DEFAULT_URL = import.meta.env.VITE_WT_URL ?? 'https://localhost:4433/'
const DEFAULT_CERT_HASH = import.meta.env.VITE_WT_CERT_HASH ?? ''

const SUPPORTED = typeof WebTransport !== 'undefined'

type Status = 'disconnected' | 'connecting' | 'connected'
type Kind = 'info' | 'error' | 'sent' | 'received'
type LogEntry = { id: number; kind: Kind; text: string }

/** One command line on the control stream. Mirrors Command in protocol.go. */
type Command =
  | { t: 'join'; room: string }
  | { t: 'leave'; room: string }
  | { t: 'msg'; room: string; body: string }

/** One frame off the event stream. Mirrors Event in protocol.go. */
type ServerEvent = {
  t: 'welcome' | 'joined' | 'left' | 'presence' | 'msg' | 'error'
  room?: string
  from?: string
  body?: string
  peers?: number
  self?: string
  error?: string
  lane?: 'stream' | 'datagram'
}

const encoder = new TextEncoder()
const decoder = new TextDecoder()

/** Decodes the base64 SHA-256 hash the Go server logs on startup. */
function decodeHash(base64: string): Uint8Array<ArrayBuffer> {
  const binary = atob(base64.trim())
  // Backed by a plain ArrayBuffer so it satisfies BufferSource.
  const bytes = new Uint8Array(new ArrayBuffer(binary.length))
  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i)
  return bytes
}

function describe(err: unknown): string {
  return err instanceof Error ? err.message : String(err)
}

/**
 * Reads 4-byte big-endian length-prefixed frames off a stream.
 *
 * The server's event stream never closes, so EOF cannot mark a message
 * boundary. Chunks also do not line up with frames -- one read can deliver half
 * a frame or three of them -- so bytes accumulate here until a whole frame is
 * available.
 */
async function readFrames(
  readable: ReadableStream<Uint8Array>,
  onFrame: (frame: Uint8Array) => void,
): Promise<void> {
  const reader = readable.getReader()
  let buf = new Uint8Array(0)
  try {
    for (;;) {
      const { value, done } = await reader.read()
      if (done) return
      if (!value?.length) continue

      const merged = new Uint8Array(buf.length + value.length)
      merged.set(buf)
      merged.set(value, buf.length)
      buf = merged

      // Drain every complete frame the buffer now holds.
      for (;;) {
        if (buf.length < 4) break
        const len = new DataView(buf.buffer, buf.byteOffset, 4).getUint32(0)
        if (buf.length < 4 + len) break
        onFrame(buf.subarray(4, 4 + len))
        buf = buf.subarray(4 + len)
      }
    }
  } finally {
    reader.releaseLock()
  }
}

export default function App() {
  const [url, setUrl] = useState(DEFAULT_URL)
  const [certHash, setCertHash] = useState(DEFAULT_CERT_HASH)
  const [room, setRoom] = useState('general')
  const [message, setMessage] = useState('hello from react')
  const [status, setStatus] = useState<Status>('disconnected')
  const [self, setSelf] = useState('')
  const [joined, setJoined] = useState<string[]>([])
  const [log, setLog] = useState<LogEntry[]>([])

  const transport = useRef<WebTransport | null>(null)
  // Both writers are acquired once at connect. A stream has a single writer at
  // a time, so calling getWriter() per send would throw on the second call --
  // and opening a fresh stream per message would waste a round trip each time.
  const control = useRef<WritableStreamDefaultWriter<Uint8Array> | null>(null)
  const datagrams = useRef<WritableStreamDefaultWriter<Uint8Array> | null>(null)
  const nextId = useRef(0)

  const append = useCallback((kind: Kind, text: string) => {
    setLog((entries) => [...entries, { id: nextId.current++, kind, text }])
  }, [])

  const onEvent = useCallback(
    (ev: ServerEvent) => {
      switch (ev.t) {
        case 'welcome':
          setSelf(ev.self ?? '')
          append('info', `you are ${ev.self}`)
          break
        case 'joined':
          setJoined((rooms) => (rooms.includes(ev.room!) ? rooms : [...rooms, ev.room!]))
          append('info', `joined ${ev.room} (${ev.peers} here)`)
          break
        case 'left':
          setJoined((rooms) => rooms.filter((r) => r !== ev.room))
          append('info', `left ${ev.room}`)
          break
        case 'presence':
          append('info', `${ev.from} ${ev.body === 'join' ? 'joined' : 'left'} ${ev.room} (${ev.peers} here)`)
          break
        case 'msg':
          append('received', `[${ev.room}/${ev.lane}] ${ev.from}: ${ev.body}`)
          break
        case 'error':
          append('error', ev.error ?? 'unknown error')
          break
      }
    },
    [append],
  )

  // The server pushes room traffic on one long-lived unidirectional stream it
  // opens at session start. Without this loop those pushes have nowhere to land.
  const readEventStreams = useCallback(
    async (wt: WebTransport) => {
      const reader = wt.incomingUnidirectionalStreams.getReader()
      try {
        for (;;) {
          const { value, done } = await reader.read()
          if (done) return
          void readFrames(value, (frame) => {
            try {
              onEvent(JSON.parse(decoder.decode(frame)) as ServerEvent)
            } catch (err) {
              append('error', `bad event frame: ${describe(err)}`)
            }
          }).catch(() => {
            // The session ended; wt.closed already reports why.
          })
        }
      } catch {
        // Same.
      } finally {
        reader.releaseLock()
      }
    },
    [append, onEvent],
  )

  // Datagrams arrive on a single readable for the whole session, so one loop
  // drains them until the session goes away. Each one holds a whole event, so
  // there is no framing to do here -- a datagram is already a message boundary.
  const readDatagrams = useCallback(
    async (wt: WebTransport) => {
      const reader = wt.datagrams.readable.getReader()
      try {
        for (;;) {
          const { value, done } = await reader.read()
          if (done) return
          if (!value?.length) continue
          try {
            onEvent(JSON.parse(decoder.decode(value)) as ServerEvent)
          } catch (err) {
            append('error', `bad datagram: ${describe(err)}`)
          }
        }
      } catch {
        // The session ended; wt.closed already reports why.
      } finally {
        reader.releaseLock()
      }
    },
    [append, onEvent],
  )

  const connect = useCallback(async () => {
    if (transport.current) return
    setStatus('connecting')

    const options: WebTransportOptions = {}
    if (certHash) {
      options.serverCertificateHashes = [{ algorithm: 'sha-256', value: decodeHash(certHash) }]
    }

    try {
      const wt = new WebTransport(url, options)
      transport.current = wt

      wt.closed
        .then(() => append('info', 'session closed'))
        .catch((err: unknown) => append('error', `session closed: ${describe(err)}`))
        .finally(() => {
          transport.current = null
          control.current = null
          datagrams.current = null
          setStatus('disconnected')
          setJoined([])
          setSelf('')
        })

      await wt.ready

      // Start reading before announcing readiness, so the welcome frame the
      // server sends on connect is not missed.
      void readEventStreams(wt)
      void readDatagrams(wt)

      // One control stream for the whole session, its writer cached below.
      const stream = await wt.createBidirectionalStream()
      control.current = stream.writable.getWriter()
      datagrams.current = wt.datagrams.writable.getWriter()

      setStatus('connected')
      append('info', `connected to ${url}`)
    } catch (err) {
      transport.current = null
      control.current = null
      datagrams.current = null
      setStatus('disconnected')
      append('error', `connect failed: ${describe(err)}`)
    }
  }, [append, certHash, readDatagrams, readEventStreams, url])

  const disconnect = useCallback(() => {
    transport.current?.close()
  }, [])

  /** Writes one newline-delimited JSON command on the cached control stream. */
  const send = useCallback(
    async (cmd: Command) => {
      const writer = control.current
      if (!writer) return
      try {
        await writer.write(encoder.encode(JSON.stringify(cmd) + '\n'))
      } catch (err) {
        append('error', `send failed: ${describe(err)}`)
      }
    },
    [append],
  )

  // Reliable lane. No local echo: the server broadcasts to every member
  // including the sender, so the message comes back like everyone else's.
  const sendOnStream = useCallback(() => {
    if (!message) return
    void send({ t: 'msg', room, body: message })
  }, [message, room, send])

  // Unreliable lane, same room rules. One datagram carries the whole command,
  // so it must fit -- oversized ones would be rejected by the transport.
  const sendOnDatagram = useCallback(async () => {
    const writer = datagrams.current
    if (!writer || !message) return
    const payload = encoder.encode(JSON.stringify({ t: 'msg', room, body: message }))
    const max = transport.current?.datagrams.maxDatagramSize ?? 0
    if (max && payload.byteLength > max) {
      append('error', `message too large for a datagram (${payload.byteLength} > ${max} bytes)`)
      return
    }
    try {
      await writer.write(payload)
    } catch (err) {
      append('error', `datagram failed: ${describe(err)}`)
    }
  }, [append, message, room])

  useEffect(() => () => transport.current?.close(), [])

  const connected = status === 'connected'
  const inRoom = joined.includes(room.trim())

  if (!SUPPORTED) {
    return (
      <main>
        <h1>WebTransport rooms</h1>
        <p className="error">This browser has no WebTransport support. Try Chrome or Edge.</p>
      </main>
    )
  }

  return (
    <main>
      <h1>WebTransport rooms {self && <span className="self">{self}</span>}</h1>

      <label>
        Server URL
        <input value={url} onChange={(e) => setUrl(e.target.value)} disabled={status !== 'disconnected'} />
      </label>

      <label>
        Certificate hash (base64 sha-256, from the server log)
        <input
          value={certHash}
          onChange={(e) => setCertHash(e.target.value)}
          disabled={status !== 'disconnected'}
          placeholder="leave empty if the certificate is publicly trusted"
        />
      </label>

      <div className="row">
        <button onClick={connect} disabled={status !== 'disconnected'}>
          {status === 'connecting' ? 'Connecting…' : 'Connect'}
        </button>
        <button onClick={disconnect} disabled={!connected}>
          Disconnect
        </button>
        <span className={`status ${status}`}>{status}</span>
      </div>

      <label>
        Room
        <input value={room} onChange={(e) => setRoom(e.target.value)} placeholder="general" />
      </label>

      <div className="row">
        <button onClick={() => void send({ t: 'join', room })} disabled={!connected || inRoom}>
          Join
        </button>
        <button onClick={() => void send({ t: 'leave', room })} disabled={!connected || !inRoom}>
          Leave
        </button>
        {joined.length > 0 && <span className="rooms">in: {joined.join(', ')}</span>}
      </div>

      <label>
        Message
        <input
          value={message}
          onChange={(e) => setMessage(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === 'Enter' && connected && inRoom) sendOnStream()
          }}
        />
      </label>

      <div className="row">
        <button onClick={sendOnStream} disabled={!connected || !inRoom}>
          Send to room (stream)
        </button>
        <button onClick={sendOnDatagram} disabled={!connected || !inRoom}>
          Send to room (datagram)
        </button>
        <button onClick={() => setLog([])} disabled={log.length === 0}>
          Clear log
        </button>
      </div>

      <ul className="log">
        {log.map((entry) => (
          <li key={entry.id} className={entry.kind}>
            {entry.text}
          </li>
        ))}
      </ul>
    </main>
  )
}
