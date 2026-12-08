import http from 'k6/http';
import { check, sleep } from 'k6';

const BASE = (__ENV.EVENTMESH_URL || 'http://127.0.0.1:8080').replace(/\/$/, '');
const TOKEN = __ENV.EVENTMESH_API_TOKEN;

export const options = {
  scenarios: {
    event_ingestion: {
      executor: 'ramping-vus',
      startVUs: 1,
      stages: [
        { duration: '30s', target: 10 },
        { duration: '60s', target: 25 },
        { duration: '30s', target: 0 },
      ],
      gracefulRampDown: '10s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<800'],
    checks: ['rate>0.99'],
  },
};

export function setup() {
  return { runId: Date.now().toString(36) + '-' + Math.random().toString(36).slice(2) };
}

export default function (data) {
  if (!TOKEN) throw new Error('Set EVENTMESH_API_TOKEN before running the test');
  const key = 'k6-' + data.runId + '-' + __VU + '-' + __ITER;
  const body = JSON.stringify({
    eventType: 'load.test',
    payload: JSON.stringify({ vu: __VU, iteration: __ITER, generatedAt: new Date().toISOString() }),
  });
  const headers = {
    Authorization: 'Bearer ' + TOKEN,
    'Content-Type': 'application/json',
    'Idempotency-Key': key,
  };
  const created = http.post(BASE + '/v1/events', body, { headers, tags: { operation: 'publish' } });
  check(created, { 'new event is persisted': (r) => r.status === 201 });
  const duplicate = http.post(BASE + '/v1/events', body, { headers, tags: { operation: 'idempotent_replay' } });
  check(duplicate, { 'duplicate returns original event': (r) => r.status === 200 });
  if (__ITER % 5 === 0) {
    const recent = http.get(BASE + '/v1/events?limit=20', {
      headers: { Authorization: 'Bearer ' + TOKEN }, tags: { operation: 'list' },
    });
    check(recent, { 'recent events query succeeds': (r) => r.status === 200 });
  }
  sleep(0.2);
}
