import { canonical, digest, hash, instant, int, record, requireValue } from '../wire/values.js';
import { open, seal } from '../wire/auth.js';
import { frame } from '../wire/frames.js';
import { permissions, verifyMessage } from '../market/rules.js';

export const maxLease = 30000;
export const retryLimit = 5;

function routeBody(config, body) {
  record(body, ['market', 'trust', 'message', 'attempt', 'round', 'issued', 'until', 'bytes']);
  requireValue(body.market === config.market && body.trust === hash(config), 'trust', '中继许可归属不符');
  digest(body.message);
  int(body.attempt, 1, retryLimit, '投递尝试');
  int(body.round, 1, Number.MAX_SAFE_INTEGER, '轮次');
  instant(body.issued);
  instant(body.until);
  requireValue(body.until > body.issued && body.until - body.issued <= maxLease, 'lease', '投递许可区间不符');
  int(body.bytes, 1, config.capacity, '记账字节');
  return body;
}

export function signRoute(config, body, key) {
  routeBody(config, body);
  return seal('route', body, key, config.relayKey);
}

export function readRoute(config, bundle) {
  record(bundle, ['dispatch', 'message'], '投递文书');
  const route = routeBody(config, open('route', bundle.dispatch, config.relayKey));
  const body = verifyMessage(config, bundle.message);
  permissions(config, body, route.issued);
  requireValue(route.message === hash(bundle.message) && route.bytes === frame(bundle.message).length &&
    route.until <= body.expires, 'lease', '内容、运力或到期边界不符');
  return { route, body };
}

function receiptBody(config, body) {
  record(body, ['market', 'trust', 'message', 'dispatch', 'attempt', 'received']);
  requireValue(body.market === config.market && body.trust === hash(config), 'trust', '回执归属不符');
  digest(body.message);
  digest(body.dispatch);
  int(body.attempt, 1, retryLimit, '回执尝试');
  instant(body.received);
  return body;
}

export function signReceipt(config, body, key) {
  receiptBody(config, body);
  return seal('Receipt', body, key, config.sinkKey);
}

export function verifyReceipt(config, envelope) {
  return receiptBody(config, open('Receipt', envelope, config.sinkKey));
}

export function receiptMatches(config, envelope, bundle) {
  const ack = verifyReceipt(config, envelope);
  const { route } = readRoute(config, bundle);
  requireValue(ack.message === route.message && ack.attempt === route.attempt &&
    ack.dispatch === hash(bundle.dispatch) && ack.received >= route.issued && ack.received < route.until,
    'receipt', '回执未绑定本次合法送达');
  return ack;
}
