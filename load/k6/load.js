// One line of the load test: OTLP batches at a fixed rate, built in Go by
// the k6/x/otlp-load extension (load/k6otlp), sent over HTTP to the
// Collector under test, or straight to one fake receiver for the baseline.
// The runner (load/run) sets every value below through the environment.
import http from 'k6/http';
import { Counter } from 'k6/metrics';
import otlp from 'k6/x/otlp-load';

const signal = __ENV.SIGNAL;
const url = `${__ENV.TARGET}/v1/${signal}`;
const batches = otlp.batches(signal, Number(__ENV.BATCH_SIZE), Number(__ENV.KEYS), Number(__ENV.KEYS_PER_BATCH));

// A refused call is a 503: a full shard queue. A failed call is anything
// else that is not a 200.
const refused = new Counter('refused_calls');
const failed = new Counter('failed_calls');

const rate = Number(__ENV.RATE);

export const options = {
  scenarios: {
    load: {
      // Calls keep coming on schedule even when replies slow down, as real
      // traffic does.
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION,
      preAllocatedVUs: Math.max(20, rate / 10),
      maxVUs: Math.max(200, rate),
    },
  },
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max', 'count'],
  // The same names as the Collector's own numbers carry (load/run/config.go).
  tags: { service: __ENV.SERVICE, line: __ENV.LINE, signal, rate: __ENV.RATE, commit: __ENV.COMMIT },
  discardResponseBodies: true,
};

export default function () {
  const batch = batches.next();
  const res = http.post(url, batch.body, {
    headers: { 'Content-Type': 'application/x-protobuf' },
    responseCallback: http.expectedStatuses(200),
  });
  if (res.status === 200) {
    batches.accept(batch.first);
  } else if (res.status === 503) {
    refused.add(1);
  } else {
    failed.add(1);
  }
}

export function teardown() {
  batches.save(__ENV.ACCEPTED_FILE);
}
