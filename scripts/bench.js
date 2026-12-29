// k6 gRPC benchmark script for Nexus StateStoreService.
//
// Workload (locked before running):
//   - 50 tenants, each with its own API key and 20 pre-seeded sessions.
//   - 90% GetSession (user reads), 10% UpdateSession (writes).
//   - Writes follow the exact same key access pattern as reads:
//       * skewed:  80% on 2 hot sessions (indices 0..1), 20% on 18 cold (2..19)
//       * uniform: uniform across all 20 sessions (0..19)
//   - Profiles (200 concurrent clients / VUs, no sleep):
//       * max:       constant-vus (200 VUs)
//       * fixed1000: constant-arrival-rate (1000 req/s, 200 VUs cap)
//
// Env vars:
//   BENCH_DATA_FILE  path to temporary JSON fixture (never commit or log keys)
//   PATTERN          skewed | uniform
//   PROFILE          max | fixed1000
//   DURATION         e.g. 15s (warmup) or 60s
//   GRPC_TARGET      default 127.0.0.1:50051

import grpc from 'k6/net/grpc';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const target = __ENV.GRPC_TARGET || '127.0.0.1:50051';
const pattern = __ENV.PATTERN || 'skewed';
const profile = __ENV.PROFILE || 'fixed1000';
const duration = __ENV.DURATION || '60s';
const dataFile = __ENV.BENCH_DATA_FILE;

if (!dataFile) {
  throw new Error('BENCH_DATA_FILE is required');
}

const tenants = JSON.parse(open(dataFile));

const grpcErrors = new Counter('nexus_bench_errors');
const grpcReads = new Counter('nexus_bench_reads');
const grpcWrites = new Counter('nexus_bench_writes');
const readLatency = new Trend('nexus_read_latency_ms', true);
const writeLatency = new Trend('nexus_write_latency_ms', true);

const client = new grpc.Client();
client.load(['../proto'], 'statestore/statestore.proto');

const scenario =
  profile === 'max'
    ? {
        executor: 'constant-vus',
        vus: 200,
        duration: duration,
      }
    : {
        executor: 'constant-arrival-rate',
        rate: 1000,
        timeUnit: '1s',
        duration: duration,
        preAllocatedVUs: 200,
        maxVUs: 200,
      };

export const options = {
  scenarios: {
    bench: scenario,
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max'],
};

let connected = false;

function pickSessionIndex() {
  if (pattern === 'skewed') {
    if (Math.random() < 0.8) {
      return Math.floor(Math.random() * 2); // 2 hot keys
    }
    return 2 + Math.floor(Math.random() * 18); // 18 cold keys
  }
  return Math.floor(Math.random() * 20);
}

export default function () {
  if (!connected) {
    client.connect(target, { plaintext: true });
    connected = true;
  }

  const tenant = tenants[Math.floor(Math.random() * tenants.length)];
  const sessionID = tenant.sessions[pickSessionIndex()];
  const params = {
    metadata: {
      authorization: `bearer ${tenant.api_key}`,
    },
    timeout: '5s',
  };

  let resp;
  const startMs = Date.now();
  if (Math.random() < 0.9) {
    grpcReads.add(1);
    resp = client.invoke(
      'statestore.StateStoreService/GetSession',
      { id: sessionID },
      params
    );
    readLatency.add(Date.now() - startMs);
  } else {
    grpcWrites.add(1);
    resp = client.invoke(
      'statestore.StateStoreService/UpdateSession',
      {
        id: sessionID,
        state: { bench: true, iter: __ITER },
      },
      params
    );
    writeLatency.add(Date.now() - startMs);
  }

  const ok = check(resp, {
    'status is OK': (r) => r && r.status === grpc.StatusOK,
  });
  if (!ok) {
    grpcErrors.add(1);
  }
}

export function teardown() {
  if (connected) {
    client.close();
  }
}
