import { canonical, hash, id, InputError, instant, requireValue } from '../wire/values.js';
import { frame, decodeChunk, frameLimit, chunkLimit } from '../wire/frames.js';
import { permissions, peerOf, verifyMessage } from './rules.js';
import { gatewayClock, log, settings, transaction } from './store.js';

export function occupancy(db) {
  const rows = db.prepare(`
    SELECT lane,count(*) AS items,sum(bytes) AS bytes
    FROM jobs WHERE state IN ('queued','inflight') GROUP BY lane
  `).all();
  const totals = { duty: {items: 0, bytes: 0}, trader: {items: 0, bytes: 0} };
  for (const row of rows) totals[row.lane] = { items: row.items, bytes: row.bytes };
  return { ...totals, bytes: totals.duty.bytes + totals.trader.bytes };
}

export function releaseExpired(db, now) {
  const expired = db.prepare(`
    SELECT digest,state FROM jobs
    WHERE expires<=? AND (state='queued' OR (state='inflight' AND lease_until<=?)) ORDER BY ordinal
  `).all(now, now);
  const mark = db.prepare("UPDATE jobs SET state='expired',lease_until=NULL WHERE digest=?");
  for (const row of expired) {
    mark.run(row.digest);
    log(db, now, 'expired', { digest: row.digest, prior: row.state });
  }
  return expired.map(row => row.digest);
}

function admitInside(db, config, envelope, now, namedPeer) {
  const body = verifyMessage(config, envelope);
  requireValue(body.peer === namedPeer, 'identity', '传输绑定和签署身份不一致');
  const digest = hash(envelope);
  const previous = db.prepare('SELECT state,digest,ordinal FROM jobs WHERE peer=? AND request=?')
    .get(body.peer, body.request);
  if (previous) {
    requireValue(previous.digest === digest, 'request_conflict', '已使用的请求号不能更换材料');
    return { digest, state: previous.state, ordinal: previous.ordinal, replayed: true };
  }
  permissions(config, body, now);
  const cost = frame(envelope).length;
  const allowance = body.lane === 'trader' ? config.capacity - config.dutyReserve : config.capacity;
  requireValue(cost <= allowance, 'too_large', '单件超出所属路径的一轮运力');
  const usage = occupancy(db);
  requireValue(usage.bytes + cost <= config.queueBytes &&
    (body.lane === 'duty' || usage.trader.bytes + cost <= config.queueBytes - config.dutyReserve),
    'queue_limit', '等待队列达到对应容量');
  const row = db.prepare(`
    INSERT INTO jobs(peer,request,digest,document,lane,shift,area,accepted,expires,bytes,state,attempt)
    VALUES(?,?,?,?,?,?,?,?,?,?,'queued',0)
  `).run(body.peer, body.request, digest, canonical(envelope), body.lane, body.shift, body.area, now, body.expires, cost);
  const ordinal = Number(row.lastInsertRowid);
  log(db, now, 'admitted', { digest, ordinal, peer: body.peer, lane: body.lane, bytes: cost });
  return { digest, state: 'queued', ordinal, replayed: false };
}

export function submit(db, envelope, peer, now) {
  id(peer);
  instant(now);
  return transaction(db, () => {
    const { config } = settings(db);
    peerOf(config, peer);
    gatewayClock(db, now);
    releaseExpired(db, now);
    return admitInside(db, config, envelope, now, peer);
  });
}

function streamBufferTotal(db, except) {
  return db.prepare('SELECT coalesce(sum(length(tail)),0) bytes FROM streams WHERE name<>?').get(except).bytes;
}

export function feed(db, { stream, peer, chunk, final = false, now }) {
  id(stream, '输入流');
  id(peer);
  instant(now);
  requireValue(typeof final === 'boolean', 'format', '结束标志需要布尔值');
  requireValue(Buffer.isBuffer(chunk) && chunk.length <= chunkLimit, 'format', '输入块超限');
  return transaction(db, () => {
    const { config } = settings(db);
    peerOf(config, peer);
    const old = db.prepare('SELECT peer,tail,input_bytes FROM streams WHERE name=?').get(stream);
    requireValue(!old || old.peer === peer, 'identity', '输入流已绑定其他身份');
    if (!old && !final) {
      requireValue(db.prepare('SELECT count(*) n FROM streams').get().n < 32, 'stream_limit', '输入流达到上限');
    }
    gatewayClock(db, now);
    releaseExpired(db, now);
    const decoded = decodeChunk(old ? Buffer.from(old.tail) : Buffer.alloc(0), chunk, final);
    const outcomes = [];
    for (const [index, event] of decoded.events.entries()) {
      if (event.kind !== 'frame') {
        outcomes.push({ index, state: 'rejected_frame', reason: event.kind, bytes: event.bytes });
        continue;
      }
      try {
        outcomes.push({ index, ...admitInside(db, config, event.value, now, peer) });
      } catch (error) {
        if (!(error instanceof InputError)) throw error;
        outcomes.push({ index, state: 'refused', reason: error.code });
      }
    }
    let tail = decoded.tail;
    if (streamBufferTotal(db, stream) + tail.length > config.bufferBytes) {
      outcomes.push({ state: 'rejected_frame', reason: 'buffer_limit', bytes: tail.length });
      tail = Buffer.alloc(0);
    }
    if (final) db.prepare('DELETE FROM streams WHERE name=?').run(stream);
    else db.prepare(`
      INSERT INTO streams VALUES(?,?,?,?)
      ON CONFLICT(name) DO UPDATE SET tail=excluded.tail,input_bytes=excluded.input_bytes
    `).run(stream, peer, tail, (old?.input_bytes ?? 0) + chunk.length);
    log(db, now, 'chunk', { stream, peer, inputBytes: chunk.length, buffered: tail.length, final, outcomes });
    return { stream, peer, inputBytes: chunk.length, buffered: tail.length, closed: final, outcomes };
  });
}
