import { randomBytes } from 'node:crypto';
import { createSocket } from 'node:dgram';
import { EventEmitter, once } from 'node:events';
import { pathToFileURL } from 'node:url';

export class Gateway extends EventEmitter {
  constructor({ id = 'a840410000000001', host = '127.0.0.1', port = 1700 } = {}) {
    super();
    if (!/^[\da-f]{16}$/i.test(id)) throw new Error('Gateway ID must contain 16 hexadecimal digits');
    this.id = Buffer.from(id, 'hex');
    this.host = host;
    this.port = port;
    this.socket = createSocket('udp4');
    this.pending = new Map();
    this.socket.on('message', packet => this.receive(packet));
    this.socket.on('error', error => this.emit('gatewayError', error));
  }

  async start() {
    const connected = once(this.socket, 'connect');
    this.socket.connect(this.port, this.host);
    await connected;
    await this.send(2, null, 4);
    this.poll = setInterval(() => this.send(2, null, 4).catch(error => this.emit('gatewayError', error)), 5000);
  }

  send(type, payload, ack, token) {
    const header = Buffer.alloc(12);
    header[0] = 2;
    if (token === undefined) {
      do { token = randomBytes(2).readUInt16BE(); } while (this.pending.has(token));
    }
    header.writeUInt16BE(token, 1);
    header[3] = type;
    this.id.copy(header, 4);
    const data = payload === null ? header : Buffer.concat([header, Buffer.from(JSON.stringify(payload))]);
    return new Promise((resolve, reject) => {
      if (ack !== null) {
        const timeout = setTimeout(() => {
          this.pending.delete(token);
          reject(new Error('Gateway Bridge did not acknowledge UDP type ' + type));
        }, 3000);
        this.pending.set(token, { ack, resolve, reject, timeout });
      }
      this.socket.send(data, error => {
        if (error) {
          clearTimeout(this.pending.get(token)?.timeout);
          this.pending.delete(token);
          reject(error);
        } else if (ack === null) {
          resolve();
        }
      });
    });
  }

  receive(packet) {
    if (packet.length < 4 || packet[0] !== 2) return;
    const token = packet.readUInt16BE(1);
    const type = packet[3];
    const request = this.pending.get(token);
    if (request?.ack === type) {
      clearTimeout(request.timeout);
      this.pending.delete(token);
      request.resolve();
    }
    if (type === 3) {
      try {
        const { txpk } = JSON.parse(packet.subarray(4));
        if (!txpk?.data) return;
        this.send(5, { txpk_ack: { error: 'NONE' } }, null, token)
          .catch(error => this.emit('gatewayError', error));
        this.emit('downlink', Buffer.from(txpk.data, 'base64'), txpk);
      } catch (error) {
        this.emit('gatewayError', error);
      }
    }
  }

  stats() {
    const time = new Date().toISOString().slice(0, 19).replace('T', ' ') + ' GMT';
    return this.send(0, { stat: { time, rxnb: 0, rxok: 0, rxfw: 0, ackr: 100, dwnb: 0, txnb: 0 } }, 1);
  }

  uplink(frame) {
    const tmst = Number((process.hrtime.bigint() / 1000n) & 0xffffffffn);
    return this.send(0, { rxpk: [{
      tmst, chan: 0, rfch: 0, freq: 923.2, stat: 1, modu: 'LORA',
      datr: 'SF10BW125', codr: '4/5', rssi: -52, lsnr: 8,
      size: frame.length, data: frame.toString('base64'),
    }] }, 1);
  }

  close() {
    clearInterval(this.poll);
    for (const request of this.pending.values()) {
      clearTimeout(request.timeout);
      request.reject(new Error('Gateway socket closed'));
    }
    this.pending.clear();
    this.socket.close();
  }
}

async function main() {
  const gateway = new Gateway({ id: process.env.LAB_GATEWAY_ID });
  gateway.on('gatewayError', error => console.error(error.message));
  try {
    await gateway.start();
    await gateway.stats();
    console.log('Gateway Bridge returned PULL_ACK and PUSH_ACK');
    if (process.argv.includes('--watch')) {
      const timer = setInterval(() => gateway.stats().catch(error => console.error(error.message)), 30000);
      await once(process, 'SIGINT');
      clearInterval(timer);
    }
  } finally {
    gateway.close();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => { console.error(error.message); process.exitCode = 1; });
}
