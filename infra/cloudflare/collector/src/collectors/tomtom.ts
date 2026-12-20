import type { Location, Payload } from '../types';
import { fetchBytes, parseJson } from '../utils/http';
export async function tomtom(loc: Location, key: string): Promise<Payload> {
  if (!key) throw new Error('missing TomTom secret');
  const url = new URL('https://api.tomtom.com/traffic/services/4/flowSegmentData/absolute/10/json');
  url.searchParams.set('point', `${loc.latitude},${loc.longitude}`); url.searchParams.set('key', key);
  const { body, fetchedTs, response } = await fetchBytes(url.toString());
  if (!response.headers.get('content-type')?.toLowerCase().includes('json')) throw new Error('invalid JSON content type');
  const data = parseJson(body) as {flowSegmentData?: unknown};
  if (!data?.flowSegmentData) throw new Error('invalid TomTom response');
  return {body, fetchedTs, eventTs: null, contentType: response.headers.get('content-type')!, extension: 'json'};
}
