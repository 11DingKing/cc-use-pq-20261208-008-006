import { createPrivateKey, createPublicKey, generateKeyPairSync, sign, verify } from 'node:crypto';
import { canonical, requireValue, record, InputError } from './values.js';

function encode(key) {
  return key.export({ type: 'spki', format: 'der' }).toString('base64');
}

function bytes(base64, size) {
  requireValue(typeof base64 === 'string' && base64.length === Math.ceil(size / 3) * 4, 'key', '编码长度不符');
  const raw = Buffer.from(base64, 'base64');
  requireValue(raw.length === size && raw.toString('base64') === base64, 'key', '需要规范 Base64');
  return raw;
}

export function identity() {
  const { publicKey, privateKey } = generateKeyPairSync('ed25519');
  return { publicKey: encode(publicKey), privateKey: privateKey.export({ type: 'pkcs8', format: 'pem' }) };
}

export function asPublic(key) {
  let value;
  try {
    value = createPublicKey({ key: bytes(key, 44), type: 'spki', format: 'der' });
  } catch {
    throw new InputError('key', '无法读取 Ed25519 公钥');
  }
  requireValue(value.asymmetricKeyType === 'ed25519' && encode(value) === key, 'key', '公钥类型或格式不符');
  return value;
}

function message(purpose, body) {
  return Buffer.from('market-uplink/v1/' + purpose + '\n' + canonical(body));
}

export function seal(purpose, body, privateKey, expected) {
  let key;
  try {
    key = createPrivateKey(privateKey);
  } catch {
    throw new InputError('key', '不能读取签发私钥');
  }
  requireValue(key.asymmetricKeyType === 'ed25519' && encode(createPublicKey(key)) === expected,
    'key', '私钥与登记不符');
  return { body, signature: sign(null, message(purpose, body), key).toString('base64') };
}

export function open(purpose, envelope, expected) {
  record(envelope, ['body', 'signature'], '签名文书');
  const signature = bytes(envelope.signature, 64);
  requireValue(verify(null, message(purpose, envelope.body), asPublic(expected), signature),
    'signature', '认证身份、载荷或用途不符');
  return envelope.body;
}
