// k6 load script for the skirt stress test.
//
// env:
//   SCENARIO        burst, download, upload, or all (default all, runs concurrently)
//   COUNT           requests per scenario (default 8)
//   CONCURRENCY     vus per scenario (default 4)
//   TIMEOUT_SECS    per-request timeout (default 30)
//   PAYLOAD_MB      payload size in whole MB (default 4)
//
// every request opens a new local connection (noConnectionReuse), which is a
// new skirt session today. echo/file/sink are reached through the tunnel
// listeners on 18080/18081/18082.
//
// summary extras: download_mbps / upload_mbps trends are per-request transfer
// throughput in MB/s (decimal), excluding connection/session setup. data_received
// and data_sent are the overall byte counts and rates across all scenarios.

import http from 'k6/http';
import crypto from 'k6/crypto';
import { check } from 'k6';
import { Trend } from 'k6/metrics';

const COUNT = Number(__ENV.COUNT || 8);
const VUS = Number(__ENV.CONCURRENCY || 4);
const TIMEOUT_SECS = Number(__ENV.TIMEOUT_SECS || 30);
const TIMEOUT = `${TIMEOUT_SECS}s`;
const PAYLOAD_MB = Number(__ENV.PAYLOAD_MB || 4);
const PAYLOAD_BYTES = PAYLOAD_MB * 1024 * 1024;
const SCENARIO = __ENV.SCENARIO || 'all';

const ECHO_URL = 'http://127.0.0.1:18080/';
const FILE_URL = 'http://127.0.0.1:18081';
const SINK_URL = 'http://127.0.0.1:18082';

const NAMES = ['burst', 'download', 'upload'];
const enabled = NAMES.filter((name) => SCENARIO === 'all' || SCENARIO === name);
if (enabled.length === 0) {
  throw new Error(`unknown SCENARIO: ${SCENARIO}`);
}

// per-request transfer throughput in MB/s, excluding connection/session setup
const downloadMbps = new Trend('download_mbps');
const uploadMbps = new Trend('upload_mbps');

export function setup() {
  if (!enabled.includes('download')) {
    return {};
  }
  const res = http.get(`${FILE_URL}/payload.sha256`, { timeout: TIMEOUT });
  return { sha: res.status === 200 ? res.body.trim() : '' };
}

export function burst() {
  const res = http.get(ECHO_URL, { timeout: TIMEOUT });
  check(res, {
    'burst 200': (r) => r.status === 200 && r.body === 'ok\n',
  });
}

export function download(data) {
  const res = http.get(`${FILE_URL}/payload`, {
    responseType: 'binary',
    timeout: TIMEOUT,
  });
  const digest = res.status === 200 ? crypto.sha256(res.body, 'hex') : '';
  check(res, {
    'download 200': (r) => r.status === 200,
    'download size': (r) => r.status === 200 && r.body.byteLength === PAYLOAD_BYTES,
    'download digest': (r) => r.status === 200 && digest === data.sha,
  });
  // receiving = first byte to last byte of the response body
  if (res.status === 200 && res.timings.receiving > 0) {
    downloadMbps.add((res.body.byteLength * 1000) / res.timings.receiving / 1e6);
  }
}

let uploadBody;
let uploadDigest;

export function upload() {
  if (!uploadBody) {
    uploadBody = crypto.randomBytes(PAYLOAD_BYTES);
    uploadDigest = crypto.sha256(uploadBody, 'hex');
  }
  const url = `${SINK_URL}/upload-${__VU}-${__ITER}`;
  const put = http.put(url, uploadBody, { timeout: TIMEOUT });
  check(put, {
    'upload 201': (r) => r.status === 201,
  });
  // sending + waiting = request start to response start (nginx acks after
  // storing the whole body), i.e. the upload transfer after session setup
  if (put.status === 201) {
    const ms = put.timings.sending + put.timings.waiting;
    if (ms > 0) {
      uploadMbps.add((PAYLOAD_BYTES * 1000) / ms / 1e6);
    }
  }
  const got = http.get(url, { responseType: 'binary', timeout: TIMEOUT });
  check(got, {
    'upload size': (r) => r.status === 200 && r.body.byteLength === PAYLOAD_BYTES,
    'upload digest': (r) =>
      r.status === 200 && crypto.sha256(r.body, 'hex') === uploadDigest,
  });
}

const scenarios = {};
// per-scenario thresholds give per-scenario summary lines; any failed request
// fails the run
const thresholds = {};
for (const name of enabled) {
  scenarios[name] = { exec: name, executor: 'shared-iterations', vus: VUS, iterations: COUNT };
  thresholds[`http_req_failed{scenario:${name}}`] = ['rate==0'];
  thresholds[`http_req_duration{scenario:${name}}`] = ['p(99)<60000'];
  thresholds[`http_req_waiting{scenario:${name}}`] = ['p(99)<60000'];
}

export const options = {
  scenarios,
  thresholds,
  noConnectionReuse: true,
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};
