import { createHash } from 'node:crypto';
import { constants, openSync, fstatSync, readSync, closeSync } from 'node:fs';

export class InputError extends Error {
  constructor(code, message) {
    super(message);
    this.code = code;
  }
}

export function requireValue(truth, code, message) {
  if (!truth) throw new InputError(code, message);
}

export function record(value, keys, label = '对象') {
  requireValue(value && Object.getPrototypeOf(value) === Object.prototype,
    'format', label + '须为对象');
  requireValue(Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key)),
    'format', label + '字段不符合约定');
  return value;
}

export function id(value, label = '标识') {
  requireValue(typeof value === 'string' && /^[a-z][a-z0-9-]{0,39}$/.test(value),
    'format', label + '须为小写标识');
  return value;
}

export function int(value, min, max, label = '整数') {
  requireValue(Number.isSafeInteger(value) && value >= min && value <= max,
    'format', label + '超出范围');
  return value;
}

export function instant(value) {
  return int(value, 0, 365 * 86400000, '事件时钟');
}

export function list(value, min, max, label = '列表') {
  requireValue(Array.isArray(value) && value.length >= min && value.length <= max,
    'format', label + '数量不符');
  return value;
}

export function choice(value, candidates, label = '类型') {
  requireValue(candidates.includes(value), 'format', label + '取值不符');
  return value;
}

export function digest(txt) {
  requireValue(typeof txt === 'string' && /^[0-9a-f]{64}$/.test(txt), 'format', '需要 SHA-256 摘要');
  return txt;
}

export function canonical(value, depth = 0) {
  requireValue(depth <= 16, 'format', '数据嵌套过深');
  if (value === null || typeof value === 'string' || typeof value === 'boolean' || Number.isSafeInteger(value)) {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return '[' + value.map(item => canonical(item, depth + 1)).join(',') + ']';
  }
  requireValue(value && Object.getPrototypeOf(value) === Object.prototype, 'format', '不支持的编码类型');
  const fields = Object.keys(value).sort().map(key => JSON.stringify(key) + ':' + canonical(value[key], depth + 1));
  return '{' + fields.join(',') + '}';
}

export function hash(value) {
  return createHash('sha256').update(canonical(value)).digest('hex');
}

export function parseBytes(buffer, strict = false) {
  let text, data;
  try {
    text = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(buffer);
    data = JSON.parse(text);
  } catch {
    throw new InputError('format', '需要 UTF-8 JSON');
  }
  const normalized = canonical(data);
  if (strict) requireValue(text === normalized, 'format', '通信帧必须是规范 JSON');
  else {
    const seen = [];
    for (const match of text.matchAll(/"(?:[^"\\]|\\.)*"|[{}\[\]]/gsu)) {
      const token = match[0];
      if (token === '{' || token === '[') {
        seen.push(token === '{' ? new Set() : null);
      } else if (token === '}' || token === ']') {
        seen.pop();
      } else if (seen.at(-1) && /^\s*:/.test(text.slice(match.index + token.length))) {
        const key = JSON.parse(token);
        requireValue(!seen.at(-1).has(key), 'format', 'JSON 中出现重复字段');
        seen.at(-1).add(key);
      }
    }
  }
  return data;
}

export function readBounded(path, limit = 1024 * 1024) {
  const fd = openSync(path, constants.O_RDONLY | constants.O_NONBLOCK);
  try {
    const file = fstatSync(fd);
    requireValue(file.isFile() && file.size <= limit, 'format', '输入不是规定大小的常规文件');
    const data = Buffer.alloc(file.size + 1);
    let offset = 0;
    while (offset < data.length) {
      const read = readSync(fd, data, offset, data.length - offset, null);
      if (!read) break;
      offset += read;
    }
    requireValue(offset <= file.size, 'format', '输入在读取时增长');
    return data.subarray(0, offset);
  } finally {
    closeSync(fd);
  }
}

export function jsonFile(path) {
  return parseBytes(readBounded(path));
}
