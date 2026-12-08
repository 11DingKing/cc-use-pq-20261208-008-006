import { canonical, hash, instant, int, requireValue } from '../wire/values.js';
import { settings, transaction, gatewayClock, log } from '../market/store.js';
import { releaseExpired } from '../market/admission.js';
import { maxLease, retryLimit, signRoute } from './permits.js';

function expireLeases(db, now) {
  releaseExpired(db, now);
  const rows = db.prepare(`
    SELECT digest,attempt FROM jobs WHERE state='inflight' AND lease_until<=? ORDER BY ordinal
  `).all(now);
  const save = db.prepare('UPDATE jobs SET state=?,lease_until=NULL WHERE digest=?');
  for (const row of rows) {
    const state = row.attempt === retryLimit ? 'unconfirmed' : 'queued';
    save.run(state, row.digest);
    log(db, now, 'lease-ended', { digest: row.digest, attempt: row.attempt, state });
  }
}

function positioned(config, lane, last) {
  const order = config.peers.filter(peer => peer.lane === lane);
  const point = order.findIndex(peer => peer.id === last);
  return [...order.slice(point + 1), ...order.slice(0, point + 1)];
}

function selectLane(db, ordered, lane, limit) {
  const queues = new Map();
  const rows = db.prepare("SELECT * FROM jobs WHERE state='queued' AND lane=? ORDER BY ordinal").all(lane);
  for (const row of rows) {
    if (!queues.has(row.peer)) queues.set(row.peer, []);
    queues.get(row.peer).push(row);
  }
  let spent = 0, last = null;
  const selected = [];
  let changed;
  do {
    changed = false;
    for (const peer of ordered) {
      const queue = queues.get(peer.id);
      if (!queue?.length) continue;
      for (let n = 0; n < peer.weight && queue.length; n++) {
        const first = queue[0];
        if (first.bytes > limit - spent) break;
        selected.push(queue.shift());
        spent += first.bytes;
        last = peer.id;
        changed = true;
      }
    }
  } while (changed && spent < limit);
  return { spent, last, selected };
}

function hold(db, config, job, round, now, duration, privateKey) {
  const attempt = job.attempt + 1;
  const until = Math.min(job.expires, now + duration);
  const dispatch = signRoute(config, {
    market: config.market, trust: hash(config), message: job.digest,
    attempt, round, issued: now, until, bytes: job.bytes
  }, privateKey);
  db.prepare('INSERT INTO attempts VALUES(?,?,?,?,?,?)')
    .run(job.digest, attempt, round, now, until, canonical(dispatch));
  db.prepare("UPDATE jobs SET state='inflight',attempt=?,lease_until=? WHERE digest=?")
    .run(attempt, until, job.digest);
  log(db, now, 'dispatched', { digest: job.digest, attempt, round, until, bytes: job.bytes });
  return { dispatch, message: JSON.parse(job.document) };
}

export function step(db, now, duration, privateKey) {
  instant(now);
  int(duration, 1, maxLease, '许可持续毫秒');
  return transaction(db, () => {
    const { config } = settings(db);
    const previous = gatewayClock(db, now);
    if (previous.round > 0) {
      const last = db.prepare('SELECT at FROM rounds WHERE round=?').get(previous.round);
      requireValue(now > last.at, 'round', '每一轮须有独立时刻');
    }
    expireLeases(db, now);
    const round = previous.round + 1;
    const duty = selectLane(db, positioned(config, 'duty', previous.last_duty), 'duty', config.capacity);
    const available = config.capacity - Math.max(duty.spent, config.dutyReserve);
    const trader = selectLane(db, positioned(config, 'trader', previous.last_trader), 'trader', available);
    const bundles = [...duty.selected, ...trader.selected]
      .map(job => hold(db, config, job, round, now, duration, privateKey));
    db.prepare('INSERT INTO rounds VALUES(?,?,?,?)').run(round, now, duty.spent, trader.spent);
    db.prepare('UPDATE meta SET round=?,last_duty=?,last_trader=?')
      .run(round, duty.last ?? previous.last_duty, trader.last ?? previous.last_trader);
    log(db, now, 'round', { round, duty: duty.spent, trader: trader.spent, forwarded: bundles.length });
    return { round, at: now, capacity: config.capacity, duty: duty.spent, trader: trader.spent, bundles };
  });
}
