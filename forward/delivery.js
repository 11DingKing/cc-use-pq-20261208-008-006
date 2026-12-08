import { canonical, hash, instant, requireValue } from '../wire/values.js';
import { gatewayClock, log, settings, sinkClock, transaction } from '../market/store.js';
import { readRoute, receiptMatches, signReceipt, verifyReceipt } from './permits.js';

export function deliver(db, bundle, now, privateKey) {
  instant(now);
  return transaction(db, () => {
    const { config, trust } = settings(db);
    const { route, body } = readRoute(config, bundle);
    const prior = db.prepare('SELECT * FROM delivered WHERE digest=?').get(route.message);
    if (prior) {
      requireValue(prior.document === canonical(bundle.message), 'integrity', '旧收件原件发生变化');
      const receipt = JSON.parse(prior.receipt);
      receiptMatches(config, receipt, { dispatch: JSON.parse(prior.dispatch), message: bundle.message });
      return { receipt, ordinal: prior.ordinal, replayed: true };
    }
    requireValue(now >= route.issued && now < route.until, 'lease', '该次送达许可尚未开始或已经结束');
    sinkClock(db, now);
    const receipt = signReceipt(config, {
      market: body.market, trust, message: route.message, dispatch: hash(bundle.dispatch),
      attempt: route.attempt, received: now
    }, privateKey);
    const result = db.prepare('INSERT INTO delivered(digest,document,dispatch,receipt,at) VALUES(?,?,?,?,?)')
      .run(route.message, canonical(bundle.message), canonical(bundle.dispatch), canonical(receipt), now);
    return { receipt, ordinal: Number(result.lastInsertRowid), replayed: false };
  });
}

export function settle(db, envelope, now) {
  instant(now);
  return transaction(db, () => {
    const { config } = settings(db);
    const ack = verifyReceipt(config, envelope);
    requireValue(now >= ack.received, 'clock', '确认尚未发生');
    const job = db.prepare('SELECT * FROM jobs WHERE digest=?').get(ack.message);
    const attempt = db.prepare('SELECT * FROM attempts WHERE digest=? AND attempt=?').get(ack.message, ack.attempt);
    requireValue(job && attempt, 'receipt', '没有此确认的实际投递尝试');
    receiptMatches(config, envelope, { dispatch: JSON.parse(attempt.dispatch), message: JSON.parse(job.document) });
    const saved = db.prepare('SELECT document,recorded FROM receipts WHERE digest=?').get(ack.message);
    if (saved) {
      requireValue(saved.document === canonical(envelope), 'receipt_conflict', '同一事项出现不同收件凭证');
      return { digest: ack.message, state: 'delivered', settledAt: saved.recorded, replayed: true };
    }
    gatewayClock(db, now);
    db.prepare('INSERT INTO receipts VALUES(?,?,?)').run(ack.message, canonical(envelope), now);
    db.prepare("UPDATE jobs SET state='delivered',lease_until=NULL,settled=? WHERE digest=?")
      .run(now, ack.message);
    log(db, now, 'settled', { digest: ack.message, attempt: ack.attempt, received: ack.received });
    return { digest: ack.message, state: 'delivered', settledAt: now, replayed: false };
  });
}
