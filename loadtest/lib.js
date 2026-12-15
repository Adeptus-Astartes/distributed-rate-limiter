import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const target = __ENV.TARGET || 'http://localhost:8080';
const checkURL = `${target}/ratelimiter.v1.RateLimitService/Check`;
const params = {
  headers: { 'Content-Type': 'application/json' },
  tags: { name: 'Check' },
};

export const allowed = new Counter('rl_allowed');
export const denied = new Counter('rl_denied');

export const baseOptions = {
  dns: { ttl: '1s', select: 'roundRobin' },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

export const baseThresholds = {
  http_req_failed: ['rate<0.01'],
  'http_req_duration{name:Check}': ['p(99)<50'],
};

export function runID() {
  return { run: Date.now().toString(36) };
}

export function randomInt(min, max) {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

export function checkLimit(entries) {
  const res = http.post(checkURL, JSON.stringify({ entries }), params);
  if (!check(res, { 'status is 200': (r) => r.status === 200 })) {
    return;
  }
  if (res.json('allowed') === true) {
    allowed.add(1);
  } else {
    denied.add(1);
  }
}
