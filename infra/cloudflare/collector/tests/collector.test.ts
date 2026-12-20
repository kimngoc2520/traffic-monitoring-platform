import { describe, it, expect, vi, afterEach } from 'vitest';
import { collect } from '../src/scheduler';
import config from '../src/generated-locations.json';
import { paths } from '../src/storage/r2_writer';
import { camera } from '../src/collectors/camera';
import { weather } from '../src/collectors/weather';
import type { Env, Location } from '../src/types';

const slot = Date.parse('2026-01-01T00:00:00Z');
const loc: Location = {location_id:'loc-01', name:'test', latitude:10, longitude:106, camera_id:'cam', camera_url:'https://giaothong.hochiminhcity.gov.vn/image'};
function setup() {
  const objects = new Map<string, {body: string | ArrayBuffer; customMetadata?: Record<string,string>}>();
  const bucket = {
    head: async (key: string) => objects.get(key) || null,
    put: async (key: string, body: string | ArrayBuffer, options?: {onlyIf?: Headers; customMetadata?: Record<string,string>}) => {
      if (options?.onlyIf && objects.has(key)) return null;
      objects.set(key, {body, customMetadata:options?.customMetadata}); return {};
    }
  };
  const env = {TRAFFIC_BUCKET:bucket, DATASET_ID:'test', ENABLE_TOMTOM:'true', ENABLE_CAMERA:'false', ENABLE_WEATHER:'true', COLLECTION_END:'2027-01-01T00:00:00Z', TOMTOM_API_KEY:'secret'} as unknown as Env;
  return {env, objects};
}
afterEach(() => vi.unstubAllGlobals());
describe('collection', () => {
  it('generates the four v2 location and camera mappings', () => {
    expect(config.mapping_version).toBe('2');
    const expected = [
      ['loc-01', 'Tran_Quoc_Hoan_Hoang_Van_Thu', 10.8013067666529, 106.662268638611, '587c8183b807da0011e33d3f'],
      ['loc-02', 'Cong_Truong_Dan_Chu_1', 10.777768, 106.682020, '5deb576d1dc17d7c5515acf9'],
      ['loc-03', 'Hai_Ba_Trung_Tran_Quoc_Toan', 10.7899088890498, 106.689380407333, '6623e2e16f998a001b252233'],
      ['loc-04', 'Nga_Tu_Thu_Duc_Le_Van_Viet', 10.8490751291612, 106.774283051491, '56df8159c062921100c143dc'],
    ];
    expect(config.locations.map(({location_id, name, latitude, longitude, camera_id}) =>
      [location_id, name, latitude, longitude, camera_id])).toEqual(expected);
    for (const location of config.locations) {
      expect(location.camera_url).toBe(`https://giaothong.hochiminhcity.gov.vn/render/ImageHandler.ashx?id=${location.camera_id}`);
    }
  });
  it('retains bytes, synchronizes slots, records failures and avoids duplicates', async () => {
    const {env, objects} = setup();
    const raw = '{ "current": {"time":"2026-01-01T00:00", "interval":900}, "utc_offset_seconds":0 }';
    const fetchMock = vi.fn(async (url: string) => url.includes('tomtom') ? new Response('', {status:403}) : new Response(raw, {headers:{'content-type':'application/json'}}));
    vi.stubGlobal('fetch', fetchMock);
    const result = await collect(slot, env);
    expect(result.filter(x => x.status === 'failure')).toHaveLength(4);
    expect(result.filter(x => x.status === 'success')).toHaveLength(4);
    const path = paths('weather','loc-01',new Date(slot).toISOString(),'json');
    expect(new TextDecoder().decode(objects.get(path.raw)!.body as ArrayBuffer)).toBe(raw);
    const meta = JSON.parse(objects.get(path.meta)!.body as string);
    expect(meta.scheduled_ts).toBe(new Date(slot).toISOString());
    expect(meta.event_ts).toBe(new Date(slot).toISOString());
    expect(meta.raw_uri).toContain(path.raw);
    expect(meta.size_bytes).toBe(new TextEncoder().encode(raw).length);
    expect(objects.has('manifests/2026-01-01T00-00-00Z.json')).toBe(true);
    const second = await collect(slot, env);
    expect(second.filter(x => x.status === 'duplicate')).toHaveLength(4);
    expect(fetchMock).toHaveBeenCalledTimes(12);
  });
  it('writes twelve complete observations and a manifest for one scheduled slot', async () => {
    const {env, objects} = setup(); env.ENABLE_CAMERA = 'true';
    const jpeg = new Uint8Array(1024); jpeg.set([255, 216]); jpeg.set([255, 217], 1022);
    const flow = '{"flowSegmentData":{"currentSpeed":20,"freeFlowSpeed":40}}';
    const current = '{"utc_offset_seconds":0,"current":{"time":"2026-01-01T00:00","interval":900}}';
    vi.stubGlobal('fetch', vi.fn(async (url: string) => {
      if (url.includes('tomtom.com')) return new Response(flow, {headers:{'content-type':'application/json'}});
      if (url.includes('open-meteo.com')) return new Response(current, {headers:{'content-type':'application/json'}});
      return new Response(jpeg, {headers:{'content-type':'image/jpeg'}});
    }));
    const results = await collect(slot, env);
    expect(results).toHaveLength(12);
    expect(results.every(item => item.status === 'success')).toBe(true);
    expect(objects.size).toBe(25);
    const iso = new Date(slot).toISOString();
    const ids = new Set<string>();
    for (const result of results) {
      const p = paths(result.source, result.location_id, iso, result.source === 'camera' ? 'jpg' : 'json');
      const raw = objects.get(p.raw)!; const sidecar = objects.get(p.meta)!;
      expect(raw).toBeDefined(); expect(sidecar).toBeDefined();
      const metadata = JSON.parse(sidecar.body as string);
      expect(metadata).toMatchObject({schema_version:'1.0', dataset_id:'test', location_id:result.location_id, mapping_version:'2', scheduled_ts:iso, source:result.source, data_mode:'real', raw_uri:`r2://traffic-raw/${p.raw}`, size_bytes:(raw.body as ArrayBuffer).byteLength});
      expect(metadata.event_id).toBe(`test:${result.source}:${result.location_id}:${iso}`);
      expect(Number.isNaN(Date.parse(metadata.fetched_ts))).toBe(false);
      expect(metadata.event_ts).toBe(result.source === 'weather' ? iso : null);
      if (result.source === 'camera') {
        expect(metadata).toMatchObject({image_uri:metadata.raw_uri, content_type:'image/jpeg'});
        expect(metadata.camera_id).toBeTruthy();
        expect(new Uint8Array(raw.body as ArrayBuffer)).toEqual(jpeg);
      } else {
        expect(metadata.content_type).toBe('application/json');
        expect(new TextDecoder().decode(raw.body as ArrayBuffer)).toBe(result.source === 'tomtom' ? flow : current);
      }
      ids.add(metadata.event_id);
    }
    expect(ids.size).toBe(12);
    const manifest = JSON.parse(objects.get('manifests/2026-01-01T00-00-00Z.json')!.body as string);
    expect(manifest).toMatchObject({schema_version:'1.0', dataset_id:'test', scheduled_ts:iso, results});
  });
  it('rejects invalid camera images', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => new Response('<html>error</html>', {headers:{'content-type':'image/jpeg'}})));
    await expect(camera(loc)).rejects.toThrow('invalid JPEG');
  });
  it('does not invent missing source timestamps', async () => {
    vi.stubGlobal('fetch', vi.fn(async () => new Response('{"current":{}}', {headers:{'content-type':'application/json'}})));
    expect((await weather(loc)).eventTs).toBeNull();
  });
  it('honors cutoff and disabled sources', async () => {
    const {env, objects} = setup(); env.COLLECTION_END = '2027-01-31T17:00:00Z';
    const cutoff = Date.parse(env.COLLECTION_END);
    expect(await collect(cutoff, env)).toEqual([]); expect(objects.size).toBe(0);
    expect(await collect(cutoff + 1, env)).toEqual([]); expect(objects.size).toBe(0);
    env.ENABLE_TOMTOM = 'false'; env.ENABLE_WEATHER = 'false';
    expect(await collect(cutoff - 1, env)).toHaveLength(12);
    expect(objects.size).toBe(1);
  });
  it('aborts slow requests and bounds retries', async () => {
    vi.useFakeTimers();
    const fetchMock = vi.fn((_url: string, options: RequestInit) => new Promise((_resolve, reject) => options.signal!.addEventListener('abort', () => reject(new Error('aborted')))));
    vi.stubGlobal('fetch', fetchMock);
    const promise = weather(loc); const expectation = expect(promise).rejects.toThrow('aborted');
    await vi.advanceTimersByTimeAsync(20000); await expectation;
    expect(fetchMock).toHaveBeenCalledTimes(2); vi.useRealTimers();
  });
});
