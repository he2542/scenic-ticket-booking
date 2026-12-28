import { scenario } from 'k6/execution';
import http from 'k6/http';
import { Counter } from 'k6/metrics';

const baseUrl = __ENV.BASE_URL || 'http://127.0.0.1:8000';
const pathPrefix = __ENV.PATH_PREFIX || '/api/v1';
const sessionId = Number(__ENV.SESSION_ID || 1);
const offset = Number(__ENV.USER_OFFSET || 100000);
const created = new Counter('booking_created_201');
const replayed = new Counter('booking_replayed_200');
const accepted = new Counter('booking_accepted_202');
const outOfStock = new Counter('booking_out_of_stock_409');
const limitExceeded = new Counter('booking_limit_exceeded_409');
const unexpected = new Counter('booking_unexpected_error');

http.setResponseCallback(http.expectedStatuses(200, 201, 202, 409));

export const options = {
  scenarios: {
    booking: {
      executor: 'shared-iterations',
      vus: Number(__ENV.VUS || 50),
      iterations: Number(__ENV.ITERATIONS || 4000),
    },
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'avg'],
};

// 所有虚拟用户共用本轮标识。
export function setup() {
  return __ENV.RUN_TAG || String(Date.now());
}

function conflictCode(res) {
  try {
    return res.json().code;
  } catch (_) {
    return null;
  }
}

export default function (runTag) {
  const i = scenario.iterationInTest;
  const body = JSON.stringify({
    request_id: `v1-${runTag}-${i}`,
    user_id: offset + i,
    session_id: sessionId,
    quantity: 1,
  });
  const res = http.post(`${baseUrl}${pathPrefix}/bookings`, body, {
    headers: { 'Content-Type': 'application/json' },
  });

  // 200 返回已有订单，202 仅表示受理。
  if (res.status === 201) created.add(1);
  else if (res.status === 200) replayed.add(1);
  else if (res.status === 202) accepted.add(1);
  else if (res.status === 409) {
    const code = conflictCode(res);
    if (code === 'OUT_OF_STOCK') outOfStock.add(1);
    else if (code === 'LIMIT_EXCEEDED') limitExceeded.add(1);
    else unexpected.add(1);
  } else unexpected.add(1);
}

export function handleSummary(data) {
  const metrics = data.metrics;
  const latency = metrics.http_req_duration.values;
  const result = {
    http_reqs: metrics.http_reqs.values.count,
    rps: metrics.http_reqs.values.rate,
    p50: latency.med,
    p95: latency['p(95)'],
    p99: latency['p(99)'],
    avg: latency.avg,
    error_rate: metrics.http_req_failed.values.rate,
    booking_created_201: metrics.booking_created_201?.values.count || 0,
    booking_replayed_200: metrics.booking_replayed_200?.values.count || 0,
    booking_accepted_202: metrics.booking_accepted_202?.values.count || 0,
    booking_out_of_stock_409: metrics.booking_out_of_stock_409?.values.count || 0,
    booking_limit_exceeded_409: metrics.booking_limit_exceeded_409?.values.count || 0,
    booking_unexpected_error: metrics.booking_unexpected_error?.values.count || 0,
  };
  const json = JSON.stringify(result, null, 2) + '\n';
  const output = { stdout: '抢票（延迟单位 ms）\n' + json };
  if (__ENV.SUMMARY_OUT) output[__ENV.SUMMARY_OUT] = json;
  return output;
}
