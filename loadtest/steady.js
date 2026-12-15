import { baseOptions, baseThresholds, checkLimit, randomInt, runID } from './lib.js';

const users = Number(__ENV.USERS || 5000);

export const options = {
  ...baseOptions,
  scenarios: {
    steady: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 500),
      timeUnit: '1s',
      duration: __ENV.DURATION || '1m',
      preAllocatedVUs: 50,
      maxVUs: 300,
    },
  },
  thresholds: {
    ...baseThresholds,
    rl_denied: ['count==0'],
  },
};

export const setup = runID;

export default function (data) {
  checkLimit({ user_id: `steady-${data.run}-${randomInt(1, users)}` });
}
