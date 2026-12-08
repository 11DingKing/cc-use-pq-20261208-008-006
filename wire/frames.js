import { canonical, int, parseBytes, requireValue, InputError } from './values.js';

export const headerBytes = 8;
export const frameLimit = 4096;
export const chunkLimit = 65536;
const sync = Buffer.from([0x4d, 0x4b, 0x54, 0x31]);

export function frame(value) {
  const body = Buffer.from(canonical(value));
  int(body.length, 2, frameLimit, '帧长');
  const header = Buffer.alloc(headerBytes);
  sync.copy(header);
  header.writeUInt32BE(body.length, 4);
  return Buffer.concat([header, body]);
}

function preserveSuffix(buffer, start) {
  const max = Math.min(sync.length - 1, buffer.length - start);
  for (let count = max; count > 0; count--) {
    const suffix = buffer.subarray(buffer.length - count);
    if (suffix.equals(sync.subarray(0, count))) return count;
  }
  return 0;
}

export function decodeChunk(prior, chunk, final = false) {
  requireValue(Buffer.isBuffer(prior) && prior.length <= frameLimit + headerBytes,
    'format', '已缓存流超限');
  requireValue(Buffer.isBuffer(chunk) && chunk.length <= chunkLimit, 'format', '输入块超限');
  const data = Buffer.concat([prior, chunk]);
  const events = [];
  let cursor = 0;
  while (cursor < data.length) {
    const start = data.indexOf(sync, cursor);
    if (start < 0) {
      const kept = preserveSuffix(data, cursor);
      if (data.length - cursor > kept) events.push({ kind: 'noise', bytes: data.length - cursor - kept });
      cursor = data.length - kept;
      break;
    }
    if (start > cursor) events.push({ kind: 'noise', bytes: start - cursor });
    cursor = start;
    if (data.length - start < headerBytes) break;
    const length = data.readUInt32BE(start + 4);
    if (length < 2 || length > frameLimit) {
      events.push({ kind: 'length', bytes: headerBytes });
      cursor = start + 1;
      continue;
    }
    const end = start + headerBytes + length;
    if (end > data.length) break;
    try {
      const value = parseBytes(data.subarray(start + headerBytes, end), true);
      events.push({ kind: 'frame', bytes: length + headerBytes, value });
    } catch (error) {
      if (!(error instanceof InputError)) throw error;
      events.push({ kind: 'invalid_body', bytes: length + headerBytes });
    }
    cursor = end;
  }
  const tail = Buffer.from(data.subarray(cursor));
  if (final && tail.length) events.push({ kind: 'truncated', bytes: tail.length });
  return { events, tail: final ? Buffer.alloc(0) : tail, inputBytes: chunk.length };
}
