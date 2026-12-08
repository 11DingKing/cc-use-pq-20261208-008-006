import { hash, instant, requireValue } from '../wire/values.js';
import { frame } from '../wire/frames.js';
import { permissions, verifyMessage } from '../market/rules.js';
import { occupancy } from '../market/admission.js';
import { settings, transaction } from '../market/store.js';

export function estimateAdmission(db, envelope, peer, now) {
  return transaction(db, () => {
    const { config } = settings(db);
    const body = verifyMessage(config, envelope);
    requireValue(peer === body.peer, 'identity', '身份 不匹配');
    instant(now);
    permissions(config, body, now);
    const bytes = frame(envelope).length;
    const occupied = occupancy(db);
    const remaining = config.queueBytes - occupied.bytes;
    const reserved = config.queueBytes - config.dutyReserve - occupied.trader.bytes;
    const limit = body.lane === 'duty' ? config.capacity : config.capacity - config.dutyReserve;
    const prior = db.prepare('SELECT digest,state FROM jobs WHERE peer=? AND request=?').get(peer, body.request);
    let result;
    if (prior) {
      result = prior.digest === hash(envelope) ? 'replayed' : 'request_conflict';
    } else if (bytes > limit) {
      result = 'too_large';
    } else if (bytes > remaining || (body.lane === 'trader' && bytes > reserved)) {
      result = 'queue_limit';
    } else {
      result = 'eligible';
    }
    return {
      result,
      lane: body.lane,
      bytes,
      maximumFrame: limit,
      remaining,
      traderRemaining: reserved,
      current: occupied
    };
  }, true);
}

export function routeInventory(db, now) {
  instant(now);
  return transaction(db, () => {
    const { config } = settings(db);
    const current = config.shifts.find(s => s.opens <= now && now < s.closes);
    const next = config.shifts.find(s => s.opens > now);
    const laneLimits = {
      duty: config.capacity,
      trader: config.capacity - config.dutyReserve
    };
    return {
      market: config.market,
      at: now,
      shift: current?.id ?? null,
      nextShift: next?.id ?? null,
      opensNext: next?.opens ?? null,
      peers: config.peers.map(peer => ({
        id: peer.id,
        lane: peer.lane,
        areas: peer.areas,
        maxFrameBytes: laneLimits[peer.lane],
        weight: peer.weight
      }))
    };
  }, true);
}
