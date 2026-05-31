import { useEffect, useMemo, useRef, useState } from 'react';
import { Client } from '@stomp/stompjs';
import SockJS from 'sockjs-client';

const SOCKET_URL = import.meta.env.VITE_SOCKET_URL ?? 'http://localhost:8082/ws';
const EXAMPLE_IMEIS = ['IMEI-00001', 'IMEI-00002', 'IMEI-00003'];

function formatTimestamp(timestamp) {
  if (!timestamp) {
    return 'Waiting for data';
  }
  return new Intl.DateTimeFormat(undefined, {
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  }).format(new Date(timestamp));
}

function telemetryRows(telemetry) {
  if (!telemetry) {
    return [];
  }

  return [
    ['IMEI', telemetry.imei],
    ['State of charge', `${telemetry.soc}%`],
    ['Charging state', telemetry.chargingState],
    ['Voltage', `${telemetry.voltage} V`],
    ['Current', `${telemetry.current} A`],
    ['Temperature', `${telemetry.temperature} C`],
    ['Cycle count', telemetry.cycleCount],
    ['Updated', formatTimestamp(telemetry.timestamp)],
  ];
}

export default function App() {
  const [imei, setImei] = useState('IMEI-00001');
  const [activeImei, setActiveImei] = useState('');
  const [connected, setConnected] = useState(false);
  const [status, setStatus] = useState('Stopped');
  const [latest, setLatest] = useState(null);
  const [events, setEvents] = useState([]);
  const clientRef = useRef(null);
  const subscriptionRef = useRef(null);

  const rows = useMemo(() => telemetryRows(latest), [latest]);

  useEffect(() => {
    return () => {
      subscriptionRef.current?.unsubscribe();
      clientRef.current?.deactivate();
    };
  }, []);

  function stopStream() {
    subscriptionRef.current?.unsubscribe();
    subscriptionRef.current = null;

    clientRef.current?.deactivate();
    clientRef.current = null;

    setConnected(false);
    setStatus('Stopped');
    setActiveImei('');
  }

  function startStream() {
    const requestedImei = imei.trim().toUpperCase();
    if (!requestedImei) {
      setStatus('Enter an IMEI');
      return;
    }

    stopStream();
    setLatest(null);
    setEvents([]);
    setActiveImei(requestedImei);
    setStatus('Connecting');

    const client = new Client({
      webSocketFactory: () => new SockJS(SOCKET_URL),
      reconnectDelay: 3000,
      onConnect: () => {
        const destination = `/topic/battery/${requestedImei}`;
        subscriptionRef.current = client.subscribe(destination, (message) => {
          const telemetry = JSON.parse(message.body);
          setLatest(telemetry);
          setEvents((previous) => [telemetry, ...previous].slice(0, 10));
        });
        setConnected(true);
        setStatus(`Subscribed to ${requestedImei}`);
      },
      onStompError: (frame) => {
        setConnected(false);
        setStatus(frame.headers.message ?? 'Broker error');
      },
      onWebSocketClose: () => {
        setConnected(false);
        setStatus((previous) => (previous === 'Stopped' ? previous : 'Disconnected'));
      },
    });

    clientRef.current = client;
    client.activate();
  }

  return (
    <main className="app-shell">
      <section className="control-panel" aria-labelledby="page-title">
        <div>
          <p className="eyebrow">Kafka + WebSocket demo</p>
          <h1 id="page-title">Battery live telemetry</h1>
        </div>

        <div className="form-row">
          <label htmlFor="imei">Battery IMEI</label>
          <input
            id="imei"
            value={imei}
            placeholder="IMEI-00001"
            onChange={(event) => setImei(event.target.value)}
            onKeyDown={(event) => {
              if (event.key === 'Enter') {
                startStream();
              }
            }}
          />
        </div>

        <div className="examples" aria-label="Example IMEIs">
          {EXAMPLE_IMEIS.map((example) => (
            <button key={example} type="button" onClick={() => setImei(example)}>
              {example}
            </button>
          ))}
        </div>

        <div className="actions">
          <button type="button" className="primary" disabled={connected} onClick={startStream}>
            Start
          </button>
          <button type="button" disabled={!clientRef.current} onClick={stopStream}>
            Stop
          </button>
        </div>

        <div className={connected ? 'status online' : 'status'}>
          <span aria-hidden="true" />
          {status}
        </div>
      </section>

      <section className="telemetry-panel" aria-label="Latest telemetry">
        <div className="panel-header">
          <div>
            <p className="eyebrow">Latest reading</p>
            <h2>{activeImei || 'No active subscription'}</h2>
          </div>
          <strong>{latest ? `${latest.soc}%` : '--'}</strong>
        </div>

        {latest ? (
          <dl className="metric-grid">
            {rows.map(([label, value]) => (
              <div key={label}>
                <dt>{label}</dt>
                <dd>{value}</dd>
              </div>
            ))}
          </dl>
        ) : (
          <div className="empty-state">Start a stream and wait for the next producer tick.</div>
        )}
      </section>

      <section className="event-log" aria-label="Recent events">
        <div className="panel-header compact">
          <div>
            <p className="eyebrow">Last 10 events</p>
            <h2>Event log</h2>
          </div>
        </div>

        {events.length > 0 ? (
          <table>
            <thead>
              <tr>
                <th>Time</th>
                <th>IMEI</th>
                <th>SOC</th>
                <th>State</th>
                <th>Current</th>
              </tr>
            </thead>
            <tbody>
              {events.map((event) => (
                <tr key={`${event.imei}-${event.timestamp}`}>
                  <td>{formatTimestamp(event.timestamp)}</td>
                  <td>{event.imei}</td>
                  <td>{event.soc}%</td>
                  <td>{event.chargingState}</td>
                  <td>{event.current} A</td>
                </tr>
              ))}
            </tbody>
          </table>
        ) : (
          <div className="empty-state">No events received yet.</div>
        )}
      </section>
    </main>
  );
}
