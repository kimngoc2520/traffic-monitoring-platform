import config from './generated-locations.json';
import { tomtom } from './collectors/tomtom';
import { camera } from './collectors/camera';
import { weather } from './collectors/weather';
import { existing, write } from './storage/r2_writer';
import type { Env, Location, Source } from './types';

type Result = {source: Source; location_id: string; status: string; error?: string};
export async function collect(scheduledTime: number, env: Env): Promise<Result[]> {
  const slot = new Date(scheduledTime).toISOString();
  const end = Date.parse(env.COLLECTION_END);
  if (!Number.isFinite(end) || scheduledTime >= end) {console.log(JSON.stringify({event:'collection_stopped', scheduled_ts:slot})); return [];}
  if (!env.DATASET_ID || !/^[a-zA-Z0-9_-]+$/.test(env.DATASET_ID)) throw new Error('invalid DATASET_ID');
  const sources: Source[] = ['tomtom', 'camera', 'weather'];
  const locations = config.locations as Location[];
  const jobs = locations.flatMap(loc => sources.map(source => ({loc, source})));
  const results: Result[] = new Array(jobs.length);
  let cursor = 0;
  async function worker() {
    while (cursor < jobs.length) {
      const i = cursor++; const {loc, source} = jobs[i];
      const result: Result = {source, location_id: loc.location_id, status: 'disabled'};
      try {
        if (env[`ENABLE_${source.toUpperCase()}` as 'ENABLE_TOMTOM'|'ENABLE_CAMERA'|'ENABLE_WEATHER'] === 'true') {
          if (await existing(env, source, loc, slot)) result.status = 'duplicate';
          else {
            const payload = source === 'tomtom' ? await tomtom(loc, env.TOMTOM_API_KEY || '') : source === 'camera' ? await camera(loc) : await weather(loc);
            result.status = await write(env, source, loc, slot, String(config.mapping_version), payload) ? 'success' : 'duplicate';
          }
        }
      } catch (error) {result.status = 'failure'; result.error = error instanceof Error ? error.message.replace(/https?:\/\/\S+/g, '[url]') : 'unknown error';}
      results[i] = result; console.log(JSON.stringify({event:'observation', scheduled_ts:slot, ...result}));
    }
  }
  await Promise.all(Array.from({length: 4}, () => worker()));
  const key = `manifests/${slot.replace(/\.\d{3}Z$/, 'Z').replaceAll(':', '-')}.json`;
  // Last invocation's manifest reflects retry outcomes; raw observations remain create-only.
  await env.TRAFFIC_BUCKET.put(key, JSON.stringify({schema_version:'1.0', dataset_id:env.DATASET_ID, scheduled_ts:slot, generated_ts:new Date().toISOString(), results}), {httpMetadata:{contentType:'application/json'}});
  return results;
}
