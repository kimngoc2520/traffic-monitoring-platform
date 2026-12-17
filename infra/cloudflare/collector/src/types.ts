export type Source = 'tomtom' | 'camera' | 'weather';
export interface Location { location_id: string; name: string; latitude: number; longitude: number; camera_id: string; camera_url: string }
export interface Env { TRAFFIC_BUCKET: R2Bucket; TOMTOM_API_KEY?: string; DATASET_ID: string; ENABLE_TOMTOM: string; ENABLE_CAMERA: string; ENABLE_WEATHER: string; COLLECTION_END: string }
export interface Payload { body: ArrayBuffer; contentType: string; eventTs: string | null; fetchedTs: string; extension: string; stale?: string }
export interface Metadata { schema_version: string; event_id: string; dataset_id: string; location_id: string; mapping_version: string; scheduled_ts: string; event_ts: string | null; fetched_ts: string; source: Source; data_mode: string; raw_uri: string; content_type: string; size_bytes: number; camera_id?: string; image_uri?: string; stale_indicator?: string }
