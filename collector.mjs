import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { subscribe } from './mqtt.mjs';

const endpoint = process.env.LAB_ELASTIC_URL || 'http://127.0.0.1:9200';
const appId = process.env.LAB_APPLICATION_ID;
const gatewayId = process.env.LAB_GATEWAY_ID || 'a840410000000001';
const index = 'lorawan-events';
const mapping = {
  properties: {
    '@timestamp': { type: 'date_nanos' }, source: { type: 'keyword' }, topic: { type: 'keyword' },
    eventType: { type: 'keyword' }, gatewayId: { type: 'keyword' }, applicationId: { type: 'keyword' },
    deviceEui: { type: 'keyword' }, deviceName: { type: 'keyword' }, activation: { type: 'keyword' },
    deduplicationId: { type: 'keyword' }, frameCounter: { type: 'long' },
    port: { type: 'integer' }, level: { type: 'keyword' }, code: { type: 'keyword' },
    payloadBytes: { type: 'integer' },
  },
};

async function request(path, method, data) {
  return fetch(new URL(path, endpoint), {
    method, body: data === undefined ? undefined : JSON.stringify(data),
    headers: { 'Content-Type': 'application/json' }, signal: AbortSignal.timeout(5000),
  });
}

async function prepareIndex() {
  const response = await request('/' + index, 'PUT', {
    settings: { number_of_shards: 1, number_of_replicas: 0 },
    mappings: mapping,
  });
  if (response.ok) return;
  const body = await response.json();
  if (response.status !== 400 || body.error?.type !== 'resource_already_exists_exception') {
    throw new Error('Could not prepare Elasticsearch index (HTTP ' + response.status + ')');
  }
}

function document(topic, payload) {
  const parts = topic.split('/');
  if (parts[0] !== 'application') {
    return {
      '@timestamp': new Date().toISOString(), source: 'gateway', topic,
      gatewayId: parts[2], eventType: parts[4], payloadBytes: payload.length,
    };
  }
  const event = JSON.parse(payload);
  const time = new Date(event.time);
  const device = event.deviceInfo ?? {};
  const profile = device.deviceProfileName?.toUpperCase() ?? '';
  return {
    '@timestamp': Number.isFinite(time.valueOf()) ? event.time : new Date().toISOString(),
    source: 'chirpstack', topic, eventType: parts[5], applicationId: parts[1], deviceEui: parts[3],
    deviceName: device.deviceName, activation: profile.endsWith('-OTAA') ? 'OTAA' : profile.endsWith('-ABP') ? 'ABP' : undefined,
    gatewayId: event.rxInfo?.[0]?.gatewayId ?? event.gatewayId, deduplicationId: event.deduplicationId,
    frameCounter: event.fCnt, port: event.fPort, level: event.level, code: event.code,
    payloadBytes: typeof event.data === 'string' ? Buffer.from(event.data, 'base64').length : undefined,
  };
}

async function indexEvent(id, entry) {
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    try {
      const response = await request('/' + index + '/_doc/' + id, 'PUT', entry);
      if (response.ok) return;
      if (response.status < 500 && response.status !== 429) {
        throw new Error('Elasticsearch rejected ' + entry.topic + ' (HTTP ' + response.status + ')');
      }
      throw new Error('Elasticsearch HTTP ' + response.status);
    } catch (error) {
      if (attempt === 3) throw error;
      await delay(500 * attempt);
    }
  }
}

async function main() {
  if (!/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(appId ?? '')) throw new Error('Set LAB_APPLICATION_ID to the application UUID');
  if (!/^[0-9a-f]{16}$/i.test(gatewayId)) throw new Error('LAB_GATEWAY_ID must contain 16 hexadecimal digits');
  await prepareIndex();
  const filters = ['application/' + appId + '/device/+/event/+', 'as923/gateway/' + gatewayId + '/event/+'];
  const pending = new Set();
  const mqtt = await subscribe(filters);
  const abort = new AbortController();
  const stop = once(process, 'SIGINT', { signal: abort.signal });
  const terminate = once(process, 'SIGTERM', { signal: abort.signal });
  mqtt.on('message', (topic, payload) => {
    let entry;
    try { entry = document(topic, payload); }
    catch { console.error('Invalid event JSON', topic); return; }
    const idSource = entry.deduplicationId ? topic + '/' + entry.deduplicationId : topic + '/' + entry['@timestamp'];
    const id = createHash('sha256').update(idSource).update(payload).digest('hex');
    if (pending.size >= 100) { console.error('Collector queue full', topic); return; }
    const task = indexEvent(id, entry).then(() => console.log('Indexed', entry.source, entry.eventType))
      .catch(error => console.error('Indexing failed:', error.message)).finally(() => pending.delete(task));
    pending.add(task);
  });
  console.log('Collecting ChirpStack MQTT events into', index);
  process.send?.('ready');
  try {
    const ended = once(mqtt, 'failure', { signal: abort.signal }).then(([error]) => { throw error; });
    await Promise.race([stop, terminate, ended]);
  } finally {
    abort.abort();
    mqtt.close();
    await Promise.allSettled(pending);
  }
}

main().catch(error => { console.error(error.message); process.exitCode = 1; });

