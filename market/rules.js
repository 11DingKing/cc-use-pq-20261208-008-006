import { asPublic, open, seal } from '../wire/auth.js';
import { canonical, choice, digest, hash, id, instant, int, list, record, requireValue } from '../wire/values.js';

export const classes = ['duty', 'trader'];
export const actions = Object.freeze({
  duty: ['aisle-check', 'cleanup-report', 'arrival'],
  trader: ['stall-ready', 'stall-packed', 'stock-note']
});

export function manifest(raw) {
  record(raw, ['market', 'relayKey', 'sinkKey', 'capacity', 'dutyReserve', 'bufferBytes', 'queueBytes', 'peers', 'shifts']);
  id(raw.market);
  asPublic(raw.relayKey);
  asPublic(raw.sinkKey);
  requireValue(raw.relayKey !== raw.sinkKey,'identity','中继和收件台身份须独立');
  int(raw.capacity, 512, 1048576, '周期容量');
  int(raw.dutyReserve, 128, raw.capacity - 128, '值守保留');
  int(raw.bufferBytes, 8192, 1048576, '总半帧上限');
  int(raw.queueBytes, raw.capacity, 4194304, '排队上限');
  list(raw.peers, 2, 32, '身份列表');
  const ids = new Set(), keys = new Set([raw.relayKey,raw.sinkKey]);
  const peers = raw.peers.map(peer => {
    record(peer, ['id', 'key', 'lane', 'areas', 'weight']);
    id(peer.id);
    asPublic(peer.key);
    choice(peer.lane, classes);
    int(peer.weight, 1, 4, '排队权重');
    list(peer.areas, 1, 16, '分区列表');
    const areas = peer.areas.map(area => id(area));
    requireValue(new Set(areas).size === areas.length, 'format', '分区重复');
    requireValue(!ids.has(peer.id) && !keys.has(peer.key), 'identity', '身份或公钥重复');
    ids.add(peer.id);
    keys.add(peer.key);
    return { ...peer, areas: areas.sort() };
  }).sort((a, b) => a.id.localeCompare(b.id, 'en'));
  list(raw.shifts, 1, 12, '场次');
  const names = new Set();
  let until = 0;
  const shifts = [...raw.shifts].sort((a, b) => a.opens - b.opens);
  for (const shift of shifts) {
    record(shift, ['id', 'opens', 'closes']);
    id(shift.id);
    instant(shift.opens);
    instant(shift.closes);
    requireValue(!names.has(shift.id) && shift.opens >= until && shift.closes > shift.opens,
      'window', '场次重名或经营窗口相交');
    until = shift.closes;
    names.add(shift.id);
  }
  return { ...raw, peers, shifts };
}

export function peerOf(config, peerId) {
  const peer = config.peers.find(entry => entry.id === id(peerId));
  requireValue(peer, 'identity', '未知发端');
  return peer;
}

export function permissions(config, body, now) {
  const peer = peerOf(config, body.peer);
  const shift = config.shifts.find(entry => entry.id === body.shift);
  requireValue(peer.lane === body.lane && peer.areas.includes(body.area) &&
    actions[body.lane].includes(body.action), 'permission', '发端不具备这个分区、路径或用途');
  requireValue(shift && body.issued >= shift.opens && body.issued <= now &&
    now < body.expires && body.expires <= shift.closes, 'window', '事项不在许可窗口内');
  return peer;
}

export function messageBody(config, body) {
  record(body, ['market', 'trust', 'peer', 'request', 'shift', 'lane', 'area', 'action', 'issued', 'expires', 'note']);
  requireValue(body.market === config.market && body.trust === hash(config), 'trust', '活动或固定配置不符');
  for (const item of ['peer', 'request', 'shift', 'area', 'action']) id(body[item], item);
  choice(body.lane, classes);
  instant(body.issued);
  instant(body.expires);
  requireValue(body.expires > body.issued, 'window', '事项有效期为空');
  requireValue(typeof body.note === 'string' && /^[a-zA-Z0-9 .-]{0,1536}$/.test(body.note),
    'format', '备注只接收有限的合成文本');
  return body;
}

export function issue(config, input, privateKey) {
  record(input, ['peer', 'request', 'shift', 'lane', 'area', 'action', 'issued', 'expires', 'note']);
  const body = messageBody(config, { market: config.market, trust: hash(config), ...input });
  permissions(config, body, body.issued);
  return seal('instruction', body, privateKey, peerOf(config, body.peer).key);
}

export function verifyMessage(config, envelope) {
  record(envelope, ['body', 'signature']);
  const body = messageBody(config, envelope.body);
  return open('instruction', envelope, peerOf(config, body.peer).key);
}
