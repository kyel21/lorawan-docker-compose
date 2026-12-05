import { makeApi, matchingName } from './chirpstack.mjs';

export async function provisionLab() {
  if (!process.env.LAB_API_TOKEN) throw new Error('Set LAB_API_TOKEN to a ChirpStack global administrator API credential');
  const call = makeApi(process.env.LAB_API_TOKEN);
  const name = 'LoRaWAN-Security';
  const gatewayId = process.env.LAB_GATEWAY_ID || 'a840410000000001';
  if (!/^[0-9a-f]{16}$/i.test(gatewayId)) throw new Error('Gateway ID must contain 16 hexadecimal digits');
  const appName = 'IoT-Security-Lab';
  const tenant = matchingName(await call('/tenants?limit=100&search=' + name), name) ?? await call('/tenants', { tenant: {
    name, description: 'LoRaWAN Security Research and Testing Environment', canHaveGateways: true,
    privateGatewaysUp: true, privateGatewaysDown: true, maxGatewayCount: 0, maxDeviceCount: 0,
  } });
  const existing = (await call('/gateways/' + gatewayId))?.gateway;
  if (existing && existing.tenantId !== tenant.id) throw new Error('Gateway already belongs to a different tenant');
  if (!existing) await call('/gateways', { gateway: {
    gatewayId, tenantId: tenant.id, name: 'Simulated-Gateway-01',
    description: 'Software-based LoRaWAN Gateway Simulator', statsInterval: 30,
  } });
  const apps = await call('/applications?limit=100&tenantId=' + tenant.id + '&search=' + appName);
  const application = matchingName(apps, appName) ?? await call('/applications', { application: {
    tenantId: tenant.id, name: appName, description: 'LoRaWAN OTAA and ABP Security Testing',
  } });
  return { tenantId: tenant.id, gatewayId, applicationId: application.id };
}


