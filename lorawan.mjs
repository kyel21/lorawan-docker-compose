import { createCipheriv, timingSafeEqual } from 'node:crypto';

function aes(key, data) {
  const cipher = createCipheriv('aes-128-ecb', key, null);
  cipher.setAutoPadding(false);
  return Buffer.concat([cipher.update(data), cipher.final()]);
}

function xor(first, second) {
  return Buffer.from(first.map((byte, index) => byte ^ second[index]));
}

function doubleBlock(block) {
  const result = Buffer.alloc(16);
  let carry = 0;
  for (let index = 15; index >= 0; index -= 1) {
    result[index] = (block[index] << 1) | carry;
    carry = block[index] >> 7;
  }
  if (carry) result[15] ^= 0x87;
  return result;
}

export function cmac(key, message) {
  const firstKey = doubleBlock(aes(key, Buffer.alloc(16)));
  const tailOffset = message.length ? Math.floor((message.length - 1) / 16) * 16 : 0;
  const last = Buffer.alloc(16);
  const tail = message.subarray(tailOffset);
  tail.copy(last);
  const complete = tail.length === 16;
  if (!complete) last[tail.length] = 0x80;
  let state = Buffer.alloc(16);
  for (let offset = 0; offset < tailOffset; offset += 16) {
    state = aes(key, xor(state, message.subarray(offset, offset + 16)));
  }
  return aes(key, xor(state, xor(last, complete ? firstKey : doubleBlock(firstKey))));
}

function cryptoHeader(type, addr, counter, direction) {
  const block = Buffer.alloc(16);
  block[0] = type;
  block[5] = direction;
  addr.copy(block, 6);
  block.writeUInt32LE(counter, 10);
  return block;
}

function payloadCipher(key, input, addr, counter, direction) {
  const block = cryptoHeader(1, addr, counter, direction);
  const output = Buffer.alloc(input.length);
  for (let offset = 0; offset < input.length; offset += 16) {
    block[15] = offset / 16 + 1;
    const chunk = input.subarray(offset, offset + 16);
    xor(chunk, aes(key, block)).copy(output, offset);
  }
  return output;
}

function dataMic(key, body, addr, counter, direction) {
  const block = cryptoHeader(0x49, addr, counter, direction);
  block[15] = body.length;
  return cmac(key, Buffer.concat([block, body])).subarray(0, 4);
}

export function buildUplink(session, counter, payload, port = 1) {
  const { addr, nwk, app } = session;
  const header = Buffer.alloc(9);
  header[0] = 0x40;
  addr.copy(header, 1);
  header.writeUInt16LE(counter & 0xffff, 6);
  header[8] = port;
  const body = Buffer.concat([header, payloadCipher(app, payload, addr, counter, 0)]);
  return Buffer.concat([body, dataMic(nwk, body, addr, counter, 0)]);
}

export function decodeDownlink(session, frame, counter = 0) {
  const { addr, nwk, app } = session;
  if (frame.length < 13 || ![0x60, 0xa0].includes(frame[0]) || !frame.subarray(1, 5).equals(addr)) return;
  const portIndex = 8 + (frame[5] & 15);
  const body = frame.subarray(0, -4);
  const expected = dataMic(nwk, body, addr, counter, 1);
  if (portIndex >= body.length || frame.readUInt16LE(6) !== (counter & 0xffff) ||
      !timingSafeEqual(frame.subarray(-4), expected)) return;
  const port = frame[portIndex];
  return { port, payload: payloadCipher(port ? app : nwk, body.subarray(portIndex + 1), addr, counter, 1) };
}

export function joinRequest(key, joinEui, devEui, nonce) {
  const body = Buffer.alloc(19);
  Buffer.from(joinEui, 'hex').reverse().copy(body, 1);
  Buffer.from(devEui, 'hex').reverse().copy(body, 9);
  body.writeUInt16LE(nonce, 17);
  return Buffer.concat([body, cmac(key, body).subarray(0, 4)]);
}

export function joinAccept(key, frame, nonce) {
  if (frame[0] !== 0x20 || ![17, 33].includes(frame.length)) throw new Error('Invalid JoinAccept frame');
  const response = Buffer.concat([frame.subarray(0, 1), aes(key, frame.subarray(1))]);
  const mic = cmac(key, response.subarray(0, -4)).subarray(0, 4);
  if (!timingSafeEqual(mic, response.subarray(-4))) throw new Error('JoinAccept MIC did not match');
  const derivation = Buffer.alloc(16);
  response.copy(derivation, 1, 1, 7);
  derivation.writeUInt16LE(nonce, 7);
  derivation[0] = 1;
  const nwk = aes(key, derivation);
  derivation[0] = 2;
  return { addr: response.subarray(7, 11), nwk, app: aes(key, derivation) };
}
