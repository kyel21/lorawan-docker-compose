const elastic = process.env.LAB_ELASTIC_URL || 'http://127.0.0.1:9200';
const kibana = process.env.LAB_KIBANA_URL || 'http://127.0.0.1:5601';
const request = (base, path, init) => fetch(new URL(path, base), { ...init, signal: AbortSignal.timeout(7000) });

async function run() {
  const health = await request(elastic, '/_cluster/health');
  if (!health.ok || !['green', 'yellow'].includes((await health.json()).status)) {
    throw new Error('Elasticsearch cluster is not ready');
  }

  const status = await request(kibana, '/api/status');
  if (!status.ok || (await status.json()).status?.overall?.level !== 'available') {
    throw new Error('Kibana is still starting or unavailable');
  }

  const dataViewId = 'lorawan-events';
  const dataViewPath = '/api/data_views/data_view';
  let dataView = await request(kibana, dataViewPath + '/' + dataViewId);
  if (dataView.status === 404) {
    dataView = await request(kibana, dataViewPath, {
      method: 'POST',
      headers: { 'kbn-xsrf': 'true', 'Content-Type': 'application/json' },
      body: JSON.stringify({ data_view: { id: dataViewId, title: 'lorawan-events', name: 'LoRaWAN Events', timeFieldName: '@timestamp' } }),
    });
  }
  if (!dataView.ok) throw new Error('Kibana data view HTTP ' + dataView.status);
  const view = (await dataView.json()).data_view;
  if (view.title !== 'lorawan-events' || view.timeFieldName !== '@timestamp') {
    throw new Error('Existing Kibana data view has different settings');
  }

  const search = await request(elastic, '/lorawan-events/_search', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      size: 0,
      query: { range: { '@timestamp': { gte: 'now-15m' } } },
      aggs: { events: { filters: { filters: {
        gateway_stats: { bool: { filter: [{ term: { source: 'gateway' } }, { term: { eventType: 'stats' } }] } },
        abp_uplink: { bool: { filter: [{ term: { activation: 'ABP' } }, { term: { eventType: 'up' } }] } },
        otaa_join: { bool: { filter: [{ term: { activation: 'OTAA' } }, { term: { eventType: 'join' } }] } },
        otaa_uplink: { bool: { filter: [{ term: { activation: 'OTAA' } }, { term: { eventType: 'up' } }] } },
      } } } },
    }),
  });
  if (!search.ok) throw new Error('Elasticsearch search HTTP ' + search.status);
  const buckets = (await search.json()).aggregations.events.buckets;
  const counts = Object.fromEntries(Object.entries(buckets).map(([key, value]) => [key, value.doc_count]));
  console.log('Indexed events from the last 15 minutes:', counts);
  if (Object.values(counts).some(count => count === 0)) throw new Error('Generate gateway, ABP and OTAA events while the collector is running');
  console.log('Kibana data view verified:', view.title);
}

run().catch(error => { console.error(error.message); process.exitCode = 1; });
