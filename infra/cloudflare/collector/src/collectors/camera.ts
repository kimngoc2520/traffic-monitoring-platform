import type { Location, Payload } from '../types';
import { fetchBytes } from '../utils/http';
export async function camera(loc: Location): Promise<Payload> {
  const url = new URL(loc.camera_url);
  if (url.protocol !== 'https:' || url.hostname !== 'giaothong.hochiminhcity.gov.vn') throw new Error('untrusted camera URL');
  const { body, fetchedTs, response } = await fetchBytes(url.toString());
  const type = response.headers.get('content-type')?.split(';')[0].toLowerCase();
  const bytes = new Uint8Array(body);
  // JPEG only: retain exact bytes and reject common HTML/error placeholders and truncated images.
  if (type !== 'image/jpeg' || bytes.length < 1024 || bytes[0] !== 255 || bytes[1] !== 216 || bytes[bytes.length-2] !== 255 || bytes[bytes.length-1] !== 217) throw new Error('invalid JPEG');
  const modified = response.headers.get('last-modified');
  const age = modified ? Date.now() - Date.parse(modified) : NaN;
  return {body, fetchedTs, eventTs: null, contentType: type, extension: 'jpg', stale: Number.isFinite(age) && age > 20 * 60_000 ? 'last_modified_older_than_20m' : 'unknown'};
}
