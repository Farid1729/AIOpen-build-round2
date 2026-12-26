import http from 'k6/http';
import exec from 'k6/execution';
import { check, sleep } from 'k6';
import { Counter, Rate } from 'k6/metrics';
import { hmac } from 'k6/crypto';

const baseURL = (__ENV.BASE_URL || 'http://localhost:8080').replace(/\/$/, '');
const storeID = __ENV.STORE_ID || 'loadtest-store';
const productID = __ENV.PRODUCT_ID || 'hot-01';
const stock = Number(__ENV.STOCK || 50000);
const secret = __ENV.WEBHOOK_SECRET || 'whsec_aiopen_r2_test';
const functionalErrors = new Rate('functional_error_rate');
const oversellCount = new Counter('oversell_count');
const soldOutCount = new Counter('sold_out_count');
const shedCount = new Counter('shed_count');
const summaryPath = __ENV.SUMMARY_PATH || 'summary.json';

export const options = {
  scenarios: {
    festival_spike: {
      executor: 'ramping-arrival-rate',
      startRate: Number(__ENV.START_ITERATIONS_PER_SEC || 25),
      timeUnit: '1s',
      preAllocatedVUs: Number(__ENV.PRE_ALLOCATED_VUS || 200),
      maxVUs: Number(__ENV.MAX_VUS || 3000),
      stages: [
        { target: Number(__ENV.TARGET_ITERATIONS_PER_SEC || 750), duration: __ENV.RAMP_DURATION || '2m' },
        { target: Number(__ENV.TARGET_ITERATIONS_PER_SEC || 750), duration: __ENV.HOLD_DURATION || '3m' },
      ],
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<500'],
    http_req_failed: ['rate<0.01'],
    functional_error_rate: ['rate<0.01'],
    oversell_count: ['count==0'],
  },
};

export function setup() {
  const userCount = Number(__ENV.MAX_VUS || 3000);
  const response = http.post(
    `${baseURL}/api/eval/setup`,
    JSON.stringify({ store_id: storeID, product_id: productID, stock, users: userCount }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  check(response, { 'eval setup succeeded': (r) => r.status === 200 });
  return {
    runID: `${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}`,
    userTokens: response.status === 200 ? response.json('users').map((user) => user.token) : [],
  };
}

export default function (data) {
  const requestID = `${data.runID}-${__VU}-${__ITER}`;
  const token = data.userTokens.length ? data.userTokens[(exec.vu.idInTest - 1) % data.userTokens.length] : '';
  const headers = {
    'Content-Type': 'application/json',
    'Idempotency-Key': `cart-${requestID}`,
    Authorization: `Bearer ${token}`,
  };
  if (__ENV.WAITING_ROOM_ENABLED === 'true') {
    const ticketResponse = http.post(
      `${baseURL}/api/waiting-room`,
      JSON.stringify({ store_id: storeID, product_id: productID }),
      { headers },
    );
    if (ticketResponse.status !== 201) {
      functionalErrors.add(1);
      return;
    }
    const ticket = ticketResponse.json('ticket_id');
    const admissionDeadline = Date.now() + 30000;
    let admitted = false;
    while (!admitted && Date.now() < admissionDeadline) {
      const statusResponse = http.get(`${baseURL}/api/waiting-room/${ticket}`, { headers });
      if (statusResponse.status === 200) {
        admitted = statusResponse.json('status') === 'ADMITTED';
      } else if (statusResponse.status === 202) {
        sleep(0.2);
      } else {
        break;
      }
    }
    if (!admitted) {
      functionalErrors.add(1);
      return;
    }
    headers['X-Waiting-Room-Ticket'] = ticket;
  }
  const reserve = http.post(
    `${baseURL}/api/cart/reserve`,
    JSON.stringify({ store_id: storeID, product_id: productID, qty: 1 }),
    { headers },
  );
  if (reserve.status !== 201) {
    if (reserve.status === 409) {
      soldOutCount.add(1);
      functionalErrors.add(0);
      inspectStock(headers.Authorization);
    } else if (reserve.status === 429) {
      shedCount.add(1);
      functionalErrors.add(0);
    } else {
      functionalErrors.add(1);
    }
    check(reserve, { 'reservation response handled': (r) => [201, 409, 429].includes(r.status) });
    return;
  }
  functionalErrors.add(0);
  const reservationID = reserve.json('reservation_id');
  const checkout = http.post(
    `${baseURL}/api/checkout`,
    JSON.stringify({ reservation_id: reservationID }),
    { headers: { ...headers, 'Idempotency-Key': `checkout-${requestID}` } },
  );
  if (checkout.status !== 201 && checkout.status !== 200) {
    functionalErrors.add(1);
    return;
  }
  const order = checkout.json();
  const webhookBody = JSON.stringify({ payment_id: order.payment_id, status: 'paid' });
  const timestamp = Math.floor(Date.now() / 1000).toString();
  const signature = hmac('sha256', secret, `${timestamp}.${webhookBody}`, 'hex');
  const webhook = http.post(`${baseURL}/api/payments/webhook`, webhookBody, {
    headers: { 'Content-Type': 'application/json', 'X-Signature': `t=${timestamp},v1=${signature}` },
  });
  const terminalStatus = webhook.status === 200 && ['CONFIRMED', 'FAILED'].includes(webhook.json('status'));
  check(webhook, { 'saga reached a terminal payment state': () => terminalStatus });
  functionalErrors.add(terminalStatus ? 0 : 1);

  inspectStock(headers.Authorization);
}

function inspectStock(authorization) {
  const catalog = http.get(`${baseURL}/api/stores/${storeID}/products`, {
    headers: { Authorization: authorization },
  });
  if (catalog.status === 200) {
    const product = catalog.json().products.find((item) => item.product_id === productID);
    if (product && (product.available < 0 || product.reserved < 0 || product.reserved > product.on_hand)) {
      oversellCount.add(1);
    }
  } else {
    functionalErrors.add(1);
  }
}

export function handleSummary(data) {
  return {
    [summaryPath]: JSON.stringify(data, null, 2),
    stdout: `requests_per_second=${data.metrics.http_reqs?.values?.rate || 0}\np95_ms=${data.metrics.http_req_duration?.values?.['p(95)'] || 0}\nerror_rate=${data.metrics.http_req_failed?.values?.rate || 0}\nfunctional_error_rate=${data.metrics.functional_error_rate?.values?.rate || 0}\nsold_out_count=${data.metrics.sold_out_count?.values?.count || 0}\nshed_count=${data.metrics.shed_count?.values?.count || 0}\noversell_count=${data.metrics.oversell_count?.values?.count || 0}\n`,
  };
}
