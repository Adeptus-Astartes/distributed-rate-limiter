import { baseOptions, baseThresholds, checkLimit, runID } from './lib.js';

const durationSeconds = 30;
const ratePerMinute = 100;
const burst = 20;
const maxAllowed = burst + Math.floor((durationSeconds * ratePerMinute) / 60) + 1;

export const options = {
  ...baseOptions,
  scenarios: {
    hot_key: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 1000),
      timeUnit: '1s',
      duration: `${durationSeconds}s`,
      preAllocatedVUs: 100,
      maxVUs: 500,
    },
  },
  thresholds: {
    ...baseThresholds,
    rl_allowed: [`count>=${maxAllowed - 10}`, `count<=${maxAllowed}`],
  },
};

export const setup = runID;

export default function (data) {
  checkLimit({ user_id: `hot-${data.run}` });
}
