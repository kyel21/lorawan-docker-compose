export function makeApi(token) {
  return async (path, data) => {
    const response = await fetch('http://127.0.0.1:8090/api' + path, {
      method: data === undefined ? 'GET' : 'POST',
      body: data === undefined ? undefined : JSON.stringify(data),
      headers: { 'Grpc-Metadata-Authorization': 'Bearer ' + token, 'Content-Type': 'application/json' },
      signal: AbortSignal.timeout(5000),
    });
    const result = await response.json();
    if (response.status === 404 && data === undefined) return null;
    if (!response.ok) throw new Error(path + ' HTTP ' + response.status + ' ' + (result.message ?? ''));
    return result;
  };
}

export const matchingName = (rows, name) => (rows?.result ?? []).find(item => item.name === name);
