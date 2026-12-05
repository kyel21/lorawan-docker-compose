import { randomBytes } from 'node:crypto';
import { fork } from 'node:child_process';
import { once } from 'node:events';
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { performance } from 'node:perf_hooks';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { provisionLab } from './provision.mjs';
import { makeApi } from './chirpstack.mjs';
import { Gateway } from './gateway.mjs';
import { buildUplink, joinAccept, joinRequest } from './lorawan.mjs';
import { subscribe, waitForEvent } from './mqtt.mjs';

const joinEui = 'a840410000000010';
const roster = [
  ['a8404100000000a1', 'Simulated-ABP-01', 'abp'],
  ['a8404100000000b1', 'Simulated-OTAA-01', 'otaa'],
  ['a8404100000000a2', 'Simulated-ABP-02', 'abp'],
  ['a8404100000000b2', 'Simulated-OTAA-02', 'otaa'],
  ['a8404100000000b3', 'Simulated-OTAA-03', 'otaa'],
];
const intervalMs = 30_000;
const runtime = fileURLToPath(new URL("./.lab-state/", import.meta.url));
const countLimit = Number(process.argv[2] ?? 0);
const call = makeApi(process.env.LAB_API_TOKEN);

function log(message) {
  console.log(`${new Date().toISOString()} ${message}`);
}

async function provision(tenant, application) {
  const app = (await call('/applications/' + application))?.application;
  if (app?.name !== 'IoT-Security-Lab' || app.tenantId !== tenant) {
    throw new Error('IoT-Security-Lab was not found in the expected tenant');
  }
  const { result = [] } = await call('/device-profiles?limit=100&tenantId=' + tenant);
  const profiles = new Map(result.map(profile => [profile.name, profile.id]));
  const devices = [];

  for (const [eui, name, mode] of roster) {
    const profileName = 'AS923-1.0.4-' + mode.toUpperCase();
    if (!profiles.has(profileName)) {
      const profile = await call('/device-profiles', { deviceProfile: {
        tenantId: tenant, name: profileName, region: 'AS923', regionConfigId: 'as923',
        macVersion: 'LORAWAN_1_0_4', regParamsRevision: 'RP002_1_0_3', uplinkInterval: 150,
        adrAlgorithmId: 'default', supportsOtaa: mode === 'otaa', flushQueueOnActivate: true,
        ...(mode === 'abp' && { abpRx1Delay: 1, abpRx2Dr: 2, abpRx2Freq: 923200000 }),
      } });
      profiles.set(profileName, profile.id);
    }
    const profileId = profiles.get(profileName);
    const path = '/devices/' + eui;
    const existing = (await call(path))?.device;
    if (existing && (existing.name !== name || existing.applicationId !== application || existing.deviceProfileId !== profileId ||
        existing.skipFcntCheck || existing.isDisabled)) {
      throw new Error(`Unexpected configuration for ${name}; existing settings were preserved`);
    }
    if (!existing) {
      await call('/devices', { device: {
        devEui: eui, name, applicationId: application, deviceProfileId: profileId,
        skipFcntCheck: false, ...(mode === 'otaa' && { joinEui }),
      } });
    }

    const device = { name, eui, mode, topic: `application/${application}/device/${eui}/event/`, nextCounter: 0 };
    if (mode === 'abp') {
      let activation = (await call(path + '/activation'))?.deviceActivation;
      if (!activation?.devAddr) {
        const { devAddr } = await call(path + '/get-random-dev-addr', { devEui: eui });
        const networkKey = randomBytes(16).toString('hex');
        await call(path + '/activate', { deviceActivation: {
          devEui: eui, devAddr, appSKey: randomBytes(16).toString('hex'), nwkSEncKey: networkKey,
          sNwkSIntKey: networkKey, fNwkSIntKey: networkKey, fCntUp: 0, nFCntDown: 0, aFCntDown: 0,
        } });
        activation = (await call(path + '/activation')).deviceActivation;
      }
      device.nextCounter = Number(activation.fCntUp ?? 0);
      device.session = {
        addr: Buffer.from(activation.devAddr, 'hex').reverse(),
        nwk: Buffer.from(activation.nwkSEncKey, 'hex'),
        app: Buffer.from(activation.appSKey, 'hex'),
      };
    } else {
      let keys = (await call(path + '/keys'))?.deviceKeys;
      if (!keys?.nwkKey) {
        await call(path + '/keys', { deviceKeys: { devEui: eui, nwkKey: randomBytes(16).toString('hex') } });
        keys = (await call(path + '/keys')).deviceKeys;
      }
      device.root = Buffer.from(keys.nwkKey, 'hex');
    }
    devices.push(device);
    log(`${existing ? 'READY' : 'ADDED'} ${name} ${eui}`);
  }
  return devices;
}

function reserveNonce(device) {
  const path = join(runtime, 'nonce-' + device.eui + '.txt');
  const nonce = existsSync(path) ? Number(readFileSync(path, 'utf8').trim()) : 0;
  if (!Number.isInteger(nonce) || nonce < 0 || nonce > 65535) {
    throw new Error('Invalid or exhausted OTAA nonce state for ' + device.name);
  }
  writeFileSync(path + '.tmp', String(nonce + 1));
  renameSync(path + '.tmp', path);
  return nonce;
}

function waitForJoinAccept(gateway) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => done(new Error('Gateway did not receive JoinAccept')), 12_000);
    function done(error, frame) {
      clearTimeout(timer);
      gateway.off('downlink', receive);
      if (error) reject(error);
      else resolve(frame);
    }
    function receive(frame) {
      if (frame[0] === 0x20) done(null, frame);
    }
    gateway.on('downlink', receive);
  });
}

async function joinDevice(device, gateway, mqtt) {
  const nonce = reserveNonce(device);
  const [event, frame] = await Promise.all([
    waitForEvent(mqtt, device.topic + 'join'),
    waitForJoinAccept(gateway),
    gateway.uplink(joinRequest(device.root, joinEui, device.eui, nonce)),
  ]);
  const session = joinAccept(device.root, frame, nonce);
  if (Buffer.from(session.addr).reverse().toString('hex') !== event.devAddr) {
    throw new Error('ChirpStack and simulator disagree on the assigned address for ' + device.name);
  }
  device.session = session;
  log(`JOIN ${device.name} ${device.eui}`);
}

async function send(device, gateway, mqtt) {
  const data = Buffer.from(JSON.stringify({
    source: 'clean-baseline', temperatureC: 24 + randomBytes(1)[0] % 7,
  }));
  const payload = data.toString('base64');
  const [event] = await Promise.all([
    waitForEvent(mqtt, device.topic + 'up', value => value.data === payload),
    gateway.uplink(buildUplink(device.session, device.nextCounter, data)),
  ]);
  if (Number(event.fCnt ?? 0) !== device.nextCounter) {
    throw new Error('Unexpected uplink counter for ' + device.name);
  }
  log(`UP ${device.name} ${device.eui} fCnt=${device.nextCounter} id=${event.deduplicationId}`);
  device.nextCounter++;
}

async function main() {
  if (!process.env.LAB_API_TOKEN) throw new Error('A ChirpStack API token is required');
  if (!Number.isSafeInteger(countLimit) || countLimit < 0) throw new Error('Pass a non-negative count');
  mkdirSync(runtime, { recursive: true });
  const stop = new AbortController();
  process.once('SIGINT', () => stop.abort());
  const { tenantId, applicationId, gatewayId } = await provisionLab();
  const devices = await provision(tenantId, applicationId);
  const collectorEnv = { ...process.env, LAB_APPLICATION_ID: applicationId, LAB_GATEWAY_ID: gatewayId };
  delete collectorEnv.LAB_API_TOKEN;
  const collector = fork(fileURLToPath(new URL('./collector.mjs', import.meta.url)), [], {
    env: collectorEnv,
    stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
  });
  try {
    const signal = AbortSignal.timeout(15000);
    await Promise.race([
      once(collector, 'message', { signal }).then(([ready]) => {
        if (ready !== 'ready') throw new Error('Unexpected collector response');
      }),
      once(collector, 'exit', { signal }).then(([code]) => { throw new Error('Collector stopped during startup: ' + code); }),
    ]).catch(error => {
      if (signal.aborted) throw new Error('Collector did not become ready');
      throw error;
    });

    collector.once('exit', () => stop.abort());
    const mqtt = await subscribe(devices.map(device => device.topic + '+'));
    const gateway = new Gateway({ id: gatewayId });
    gateway.on('gatewayError', error => log('GATEWAY ' + error.message));
    try {
      await gateway.start();
      for (const device of devices.filter(device => device.mode === 'otaa')) {
        if (stop.signal.aborted) return;
        await joinDevice(device, gateway, mqtt);
      }
      log('RUNNING: one uplink every 30 seconds through one gateway');
      for (let sent = 0; !stop.signal.aborted && (countLimit === 0 || sent < countLimit); sent++) {
        const started = performance.now();
        await gateway.stats();
        await send(devices[sent % devices.length], gateway, mqtt);
        if (countLimit === 0 || sent + 1 < countLimit) {
          await delay(Math.max(0, intervalMs - (performance.now() - started)), undefined, { signal: stop.signal });
        }
      }
      await delay(1500, undefined, { signal: stop.signal });
    } finally {
      gateway.close();
      mqtt.close();
    }
  } finally {
    if (collector.exitCode === null && collector.signalCode === null) collector.kill();
  }
}

main().catch(error => {
  if (error.name === 'AbortError') return;
  console.error(error.message);
  process.exitCode = 1;
});


