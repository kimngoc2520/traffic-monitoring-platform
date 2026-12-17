import type { Env, Location, Metadata, Payload, Source } from '../types';
export function paths(source: Source, location: string, slot: string, extension: string) {
  const date = slot.slice(0, 10), time = slot.slice(11, 19).replaceAll(':', '-');
  const prefix = `${source}/date=${date}/${location}/${time}`;
  return { raw: `${prefix}.${extension}`, meta: `${prefix}.meta.json` };
}
const createOnly = () => new Headers({'If-None-Match': '*'});
export async function existing(env: Env, source: Source, loc: Location, slot: string): Promise<boolean> {
  const p = paths(source, loc.location_id, slot, source === 'camera' ? 'jpg' : 'json');
  const object = await env.TRAFFIC_BUCKET.head(p.raw);
  if (!object) return false;
  // Metadata is embedded in the atomic raw write so an interrupted sidecar can be repaired.
  const metadata = object.customMetadata?.contract;
  if (!metadata) throw new Error('existing raw object lacks recovery metadata');
  await env.TRAFFIC_BUCKET.put(p.meta, metadata, {onlyIf: createOnly(), httpMetadata: {contentType: 'application/json'}});
  return true;
}
export async function write(env: Env, source: Source, loc: Location, slot: string, mapping: string, payload: Payload): Promise<boolean> {
  const p = paths(source, loc.location_id, slot, payload.extension);
  const uri = `r2://traffic-raw/${p.raw}`;
  const meta: Metadata = {schema_version: '1.0', event_id: `${env.DATASET_ID}:${source}:${loc.location_id}:${slot}`, dataset_id: env.DATASET_ID, location_id: loc.location_id, mapping_version: mapping, scheduled_ts: slot, event_ts: payload.eventTs, fetched_ts: payload.fetchedTs, source, data_mode: 'real', raw_uri: uri, content_type: payload.contentType, size_bytes: payload.body.byteLength};
  if (source === 'camera') {meta.camera_id = loc.camera_id; meta.image_uri = uri; meta.stale_indicator = payload.stale;}
  const contract = JSON.stringify(meta);
  const result = await env.TRAFFIC_BUCKET.put(p.raw, payload.body, {onlyIf: createOnly(), httpMetadata: {contentType: payload.contentType}, customMetadata: {contract}});
  if (!result) { await existing(env, source, loc, slot); return false; }
  await env.TRAFFIC_BUCKET.put(p.meta, contract, {onlyIf: createOnly(), httpMetadata: {contentType: 'application/json'}});
  return true;
}
