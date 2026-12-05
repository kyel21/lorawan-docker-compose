import { randomBytes } from 'node:crypto';
import { EventEmitter } from 'node:events';
import { createConnection } from 'node:net';

function mqttString(value) {
  const text = Buffer.from(value);
  const length = Buffer.alloc(2);
  length.writeUInt16BE(text.length);
  return Buffer.concat([length, text]);
}

function packet(type, payload = Buffer.alloc(0)) {
  const size = [];
  let left = payload.length;
  do {
    let byte = left % 128;
    left = Math.floor(left / 128);
    if (left) byte |= 128;
    size.push(byte);
  } while (left);
  return Buffer.concat([Buffer.from([type, ...size]), payload]);
}

export async function subscribe(filters, { host = '127.0.0.1', port = 1883 } = {}) {
  const events = new EventEmitter();
  const socket = createConnection({ host, port });
  let buffer = Buffer.alloc(0);
  let ping;
  let closing = false;
  const subscribed = new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('MQTT subscribe timed out')), 5000);
    function fail(error) {
      clearTimeout(timer);
      reject(error);
      if (!closing) events.emit('failure', error);
    }
    socket.on('error', fail);
    socket.on('close', () => {
      clearInterval(ping);
      if (!closing) fail(new Error('MQTT connection closed'));
    });
    socket.on('connect', () => {
      const clientId = 'sim-' + randomBytes(8).toString('hex');
      socket.write(packet(0x10, Buffer.concat([mqttString('MQTT'), Buffer.from([4, 2, 0, 30]), mqttString(clientId)])));
      ping = setInterval(() => socket.write(packet(0xc0)), 15000);
    });
    socket.on('data', chunk => {
      buffer = Buffer.concat([buffer, chunk]);
      while (buffer.length >= 2) {
        let length = 0;
        let index = 1;
        for (; index < buffer.length && index <= 4; index += 1) {
          length += (buffer[index] & 127) * 128 ** (index - 1);
          if ((buffer[index] & 128) === 0) break;
        }
        if (index > 4) { socket.destroy(new Error('Malformed MQTT frame')); return; }
        if (index >= buffer.length || buffer.length < index + 1 + length) return;
        const type = buffer[0] >> 4;
        const frame = buffer.subarray(index + 1, index + 1 + length);
        buffer = buffer.subarray(index + 1 + length);
        if (type === 2 && frame[1] === 0) {
          const subscriptions = filters.map(filter => Buffer.concat([mqttString(filter), Buffer.of(0)]));
          socket.write(packet(0x82, Buffer.concat([Buffer.of(0, 1), ...subscriptions])));
        } else if (type === 2) {
          fail(new Error('MQTT connection refused'));
        } else if (type === 9) {
          clearTimeout(timer);
          if (frame.length === 2 + filters.length && frame.subarray(2).every(code => code === 0)) resolve();
          else fail(new Error('MQTT subscription refused'));
        } else if (type === 3 && frame.length >= 2) {
          const topicEnd = frame.readUInt16BE() + 2;
          if (topicEnd <= frame.length) events.emit('message', frame.toString('utf8', 2, topicEnd), frame.subarray(topicEnd));
        }
      }
    });
  });
  events.close = () => {
    closing = true;
    clearInterval(ping);
    socket.destroy();
  };
  try {
    await subscribed;
    return events;
  } catch (error) {
    events.close();
    throw error;
  }
}

export function waitForEvent(mqtt, topic, match = () => true, timeoutMs = 12000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => cleanup(new Error('Timed out waiting for ' + topic)), timeoutMs);
    function cleanup(error, event) {
      clearTimeout(timer);
      mqtt.off('message', onMessage);
      mqtt.off('failure', cleanup);
      if (error) reject(error);
      else resolve(event);
    }
    function onMessage(actual, payload) {
      if (actual !== topic) return;
      try {
        const event = JSON.parse(payload);
        if (match(event)) cleanup(null, event);
      } catch (error) {
        cleanup(error);
      }
    }
    mqtt.on('message', onMessage);
    mqtt.once('failure', cleanup);
  });
}
