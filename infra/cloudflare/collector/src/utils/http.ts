export async function fetchBytes(url: string): Promise<{response: Response; body: ArrayBuffer; fetchedTs: string}> {
  for (let attempt = 0; attempt < 2; attempt++) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 10000);
    try {
      const response = await fetch(url, { signal: controller.signal, redirect: 'error' });
      if (!response.ok) {
        if (attempt === 0 && response.status >= 500) continue;
        throw new Error(`HTTP ${response.status}`);
      }
      const size = Number(response.headers.get('content-length') || 0);
      if (size > 5_000_000) throw new Error('response too large');
      const body = await response.arrayBuffer();
      if (body.byteLength > 5_000_000) throw new Error('response too large');
      return { response, body, fetchedTs: new Date().toISOString() };
    } catch (error) {
      if (attempt === 1 || (error instanceof Error && (error.message.startsWith('HTTP ') || error.message === 'response too large'))) throw error;
    } finally { clearTimeout(timer); }
  }
  throw new Error('request failed');
}
export function parseJson(body: ArrayBuffer): unknown { return JSON.parse(new TextDecoder().decode(body)); }
