import { check } from 'k6';
import http from 'k6/http';

const baseUrl = __ENV.BASE_URL || 'http://127.0.0.1:8000';
const pathPrefix = __ENV.PATH_PREFIX || '/api/v1';
const sessionId = Number(__ENV.SESSION_ID || 1);

export const options = {
  vus: Number(__ENV.VUS || 50),
  duration: __ENV.DURATION || '20s',
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'avg'],
};

export default function () {
  const response = http.get(`${baseUrl}${pathPrefix}/sessions/${sessionId}`);
  check(response, {
    '场次查询成功且包含余票': (res) => {
      if (res.status !== 200) return false;
      try {
        return typeof res.json().available_stock === 'number';
      } catch (_) {
        return false;
      }
    },
  });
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
    check_pass_rate: metrics.checks.values.rate,
  };
  const json = JSON.stringify(result, null, 2) + '\n';
  const output = { stdout: '场次查询（延迟单位 ms）\n' + json };
  if (__ENV.SUMMARY_OUT) output[__ENV.SUMMARY_OUT] = json;
  return output;
}
