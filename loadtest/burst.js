import { baseOptions, baseThresholds, checkLimit, randomInt, runID } from './lib.js';

const users = Number(__ENV.USERS || 200);
const peak = Number(__ENV.PEAK || 2000);

export const options = {
  ...baseOptions,
  scenarios: {
    burst: {
      executor: 'ramping-arrival-rate',
      startRate: 100,
      timeUnit: '1s',
      preAllocatedVUs: 100,
      maxVUs: 1000,
      stages: [
        { target: 100, duration: '10s' },
        { target: peak, duration: '5s' },
        { target: peak, duration: '20s' },
        { target: 100, duration: '5s' },
        { target: 100, duration: '10s' },
      ],
    },
  },
  thresholds: {
    ...baseThresholds,
    rl_allowed: ['count>0'],
    rl_denied: ['count>0'],
  },
};

export const setup = runID;

export default function (data) {
  checkLimit({ user_id: `burst-${data.run}-${randomInt(1, users)}` });
}
