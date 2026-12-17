import type { Location, Payload } from '../types';
import { fetchBytes, parseJson } from '../utils/http';
export async function weather(loc: Location): Promise<Payload> {
  const url = new URL('https://api.open-meteo.com/v1/forecast');
  url.searchParams.set('latitude', String(loc.latitude)); url.searchParams.set('longitude', String(loc.longitude));
  url.searchParams.set('current', 'temperature_2m,relative_humidity_2m,precipitation,rain,weather_code,wind_speed_10m'); url.searchParams.set('timezone', 'UTC');
  const { body, fetchedTs, response } = await fetchBytes(url.toString());
  if (!response.headers.get('content-type')?.toLowerCase().includes('json')) throw new Error('invalid JSON content type');
  const data = parseJson(body) as {current?: {time?: string}; utc_offset_seconds?: number};
  if (!data?.current) throw new Error('invalid weather response');
  const t = data.current.time; const date = t && data.utc_offset_seconds === 0 ? new Date(t.endsWith('Z') ? t : `${t}Z`) : null;
  return {body, fetchedTs, eventTs: date && !isNaN(date.getTime()) ? date.toISOString() : null, contentType: response.headers.get('content-type')!, extension: 'json'};
}
