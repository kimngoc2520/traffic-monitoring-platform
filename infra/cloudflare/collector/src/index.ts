import { collect } from './scheduler';
import type { Env } from './types';
export default {
  async scheduled(event: ScheduledController, env: Env): Promise<void> { await collect(event.scheduledTime, env); },
  async fetch(): Promise<Response> { return new Response('Not found', {status: 404}); }
};
