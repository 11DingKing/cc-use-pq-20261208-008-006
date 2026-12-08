import { DatabaseSync } from 'node:sqlite';
import { canonical, hash, instant, requireValue } from '../wire/values.js';
import { manifest } from './rules.js';

const bindingSchema = `
  CREATE TABLE binding(singleton INTEGER PRIMARY KEY CHECK(singleton=1),config TEXT NOT NULL,trust TEXT NOT NULL) STRICT;
`;

const databaseSchemas = {
  gateway: bindingSchema + `
    CREATE TABLE meta(singleton INTEGER PRIMARY KEY CHECK(singleton=1),now INTEGER NOT NULL,
      round INTEGER NOT NULL,last_duty TEXT NOT NULL,last_trader TEXT NOT NULL) STRICT;
    INSERT INTO meta VALUES(1,0,0,'','');
    CREATE TABLE streams(name TEXT PRIMARY KEY,peer TEXT NOT NULL,tail BLOB NOT NULL,
      input_bytes INTEGER NOT NULL) STRICT;
    CREATE TABLE jobs(ordinal INTEGER PRIMARY KEY,peer TEXT NOT NULL,request TEXT NOT NULL,
      digest TEXT NOT NULL UNIQUE,document TEXT NOT NULL,lane TEXT NOT NULL,shift TEXT NOT NULL,area TEXT NOT NULL,
      accepted INTEGER NOT NULL,expires INTEGER NOT NULL,bytes INTEGER NOT NULL,
      state TEXT NOT NULL,attempt INTEGER NOT NULL,lease_until INTEGER,settled INTEGER,
      UNIQUE(peer,request)) STRICT;
    CREATE INDEX queue ON jobs(state,lane,peer,ordinal);
    CREATE TABLE attempts(digest TEXT NOT NULL REFERENCES jobs(digest), attempt INTEGER NOT NULL,
      round INTEGER NOT NULL, started INTEGER NOT NULL, expires INTEGER NOT NULL,
      dispatch TEXT NOT NULL, PRIMARY KEY(digest,attempt)) STRICT;
    CREATE TABLE receipts(digest TEXT PRIMARY KEY REFERENCES jobs(digest),document TEXT NOT NULL,
      recorded INTEGER NOT NULL) STRICT;
    CREATE TABLE rounds(round INTEGER PRIMARY KEY,at INTEGER NOT NULL,duty INTEGER NOT NULL,trader INTEGER NOT NULL) STRICT;
    CREATE TABLE journal(ordinal INTEGER PRIMARY KEY,at INTEGER NOT NULL,event TEXT NOT NULL,detail TEXT NOT NULL) STRICT;
  `,
  sink: bindingSchema + `
    CREATE TABLE delivered(ordinal INTEGER PRIMARY KEY,digest TEXT NOT NULL UNIQUE,
      document TEXT NOT NULL,dispatch TEXT NOT NULL,receipt TEXT NOT NULL,at INTEGER NOT NULL) STRICT;
    CREATE TABLE sink_clock(singleton INTEGER PRIMARY KEY CHECK(singleton=1),at INTEGER NOT NULL) STRICT;
    INSERT INTO sink_clock VALUES(1,0);
  `
};

export function transaction(db, fn, readonly = false) {
  db.exec(readonly ? 'BEGIN' : 'BEGIN IMMEDIATE');
  try {
    const result = fn();
    db.exec('COMMIT');
    return result;
  } catch (error) {
    if (db.isTransaction) db.exec('ROLLBACK');
    throw error;
  }
}

export function connect(path, role) {
  requireValue(Object.hasOwn(databaseSchemas, role), 'storage', '未知数据库职责');
  const db = new DatabaseSync(path);
  const version = role === 'gateway' ? 801 : 802;
  try {
    db.exec('PRAGMA foreign_keys=ON; PRAGMA trusted_schema=OFF; PRAGMA busy_timeout=5000');
    transaction(db, () => {
      const { user_version: current } = db.prepare('PRAGMA user_version').get();
      requireValue(current === 0 || current === version, 'storage', '文件属于另一业务职责');
      if (current === 0) {
        const { n } = db.prepare("SELECT count(*) n FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'").get();
        requireValue(n === 0, 'storage', '不能覆盖既有数据库');
        db.exec(databaseSchemas[role]);
        db.exec('PRAGMA user_version=' + version);
      }
    });
    return db;
  } catch (error) {
    db.close();
    throw error;
  }
}

export function settings(db) {
  const row = db.prepare('SELECT config,trust FROM binding WHERE singleton=1').get();
  requireValue(row, 'unbound', '先绑定固定配置');
  const config = manifest(JSON.parse(row.config));
  requireValue(hash(config) === row.trust, 'integrity', '配置摘要不一致');
  return { config, trust: row.trust };
}

export function bind(db, supplied, expected) {
  const config = manifest(supplied);
  const trust = hash(config);
  requireValue(trust === expected, 'trust', '外部可信配置摘要不符');
  return transaction(db, () => {
    const old = db.prepare('SELECT trust FROM binding').get();
    if (old) requireValue(old.trust === trust, 'trust', '该库已固定其他配置');
    else db.prepare('INSERT INTO binding VALUES(1,?,?)').run(canonical(config), trust);
    return { market: config.market, trust, replayed: Boolean(old) };
  });
}

export function gatewayClock(db, now) {
  instant(now);
  const state = db.prepare('SELECT * FROM meta').get();
  requireValue(now >= state.now, 'clock', '中继业务时刻倒序');
  db.prepare('UPDATE meta SET now=?').run(now);
  return state;
}

export function log(db, at, event, detail) {
  db.prepare('INSERT INTO journal(at,event,detail) VALUES(?,?,?)').run(at, event, canonical(detail));
}

export function sinkClock(db, now) {
  instant(now);
  requireValue(now >= db.prepare('SELECT at FROM sink_clock').get().at, 'clock', '收件台时钟倒序');
  db.prepare('UPDATE sink_clock SET at=?').run(now);
}
