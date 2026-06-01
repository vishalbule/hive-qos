/**
 * Hive QoS collector for hls.js.
 * Author : Vishal Bule
 * 
 * Responsibilities:
 *   1. Capture two telemetry concerns from the assignment:
 *      - current video quality (LEVEL_SWITCHED)
 *      - beginning and end of a buffering state (BUFFER_STALLED → playing)
 *   2. Buffer events client-side, flush on a schedule and on tab close.
 *   3. Survive page unload via navigator.sendBeacon.
 *
 * Non-goals (kept simple on purpose):
 *   - aggregation: done server-side.
 *   - retry policy: 3 attempts max, then drop and increment a counter.
 *   - cross-tab dedup: a clientId is bound to one tab.
 */

import Hls from "hls.js";

export type TelemetryEvent =
  | { event: "session_start"; payload: Record<string, unknown> }
  | { event: "session_end"; payload: { duration_ms: number } }
  | { event: "quality_change"; payload: { quality: string; bitrate?: number } }
  | { event: "buffer_start"; payload: { quality: string | null } }
  | { event: "buffer_end"; payload: { duration_ms: number; quality: string | null } };

export interface CollectorConfig {
  ingestUrl: string;
  customerId: string;
  contentId: string;
  /** Browser-stable identifier for this viewer session. */
  clientId?: string;
  /** Send batches at most this often, ms. Default 5s. */
  flushIntervalMs?: number;
  /** Maximum events kept in the in-memory buffer. Default 100. */
  maxBufferSize?: number;
  /**
   * When true, every captured event is also logged to console.debug.
   * Useful during development to confirm hls.js events are being hooked
   * correctly. Default false.
   */
  debug?: boolean;
}

interface OutgoingMessage {
  customerId: string;
  contentId: string;
  clientId: string;
  timestampInfo: { agent: number };
  event: TelemetryEvent["event"];
  payload: Record<string, unknown>;
}

const STORAGE_KEY = "hive_client_id";

function getOrCreateClientId(): string {
  try {
    const existing = sessionStorage.getItem(STORAGE_KEY);
    if (existing) return existing;
    const fresh = crypto.randomUUID();
    sessionStorage.setItem(STORAGE_KEY, fresh);
    return fresh;
  } catch {
    return crypto.randomUUID();
  }
}

export class HiveCollector {
  private readonly cfg: Required<CollectorConfig>;
  private readonly buffer: OutgoingMessage[] = [];
  private currentQuality: string | null = null;
  private bufferStartTs: number | null = null;
  private flushTimer: number | null = null;
  private droppedBatches = 0;
  private sessionStartTs: number;

  constructor(config: CollectorConfig) {
    this.cfg = {
      ingestUrl: config.ingestUrl,
      customerId: config.customerId,
      contentId: config.contentId,
      clientId: config.clientId ?? getOrCreateClientId(),
      flushIntervalMs: config.flushIntervalMs ?? 5000,
      maxBufferSize: config.maxBufferSize ?? 100,
      debug: config.debug ?? false,
    };
    this.sessionStartTs = Date.now();

    this.enqueue({ event: "session_start", payload: {} });

    this.flushTimer = window.setInterval(() => {
      void this.flush();
    }, this.cfg.flushIntervalMs);

    // Survive tab close: sendBeacon is the only thing browsers guarantee.
    window.addEventListener("visibilitychange", () => {
      if (document.visibilityState === "hidden") this.flushBeacon();
    });
    window.addEventListener("pagehide", () => this.flushBeacon());
  }

  /**
   * Wire this collector to an hls.js instance and its <video> element.
   */
  attach(hls: Hls, video: HTMLVideoElement): void {
    hls.on(Hls.Events.LEVEL_SWITCHED, (_evt, data) => {
      const level = hls.levels[data.level];
      if (!level) return;
      const quality = `${level.height}p`;
      this.currentQuality = quality;
      this.enqueue({
        event: "quality_change",
        payload: { quality, bitrate: level.bitrate },
      });
    });

    hls.on(Hls.Events.BUFFER_STALLED_ERROR, () => {
      if (this.bufferStartTs !== null) return; // already in stall
      this.bufferStartTs = Date.now();
      this.enqueue({
        event: "buffer_start",
        payload: { quality: this.currentQuality },
      });
    });

    // BUFFER_STALLED_ERROR fires on stall; we close the stall on the next
    // 'playing' event from the <video> element, which is the canonical
    // "resumed playback" signal.
    video.addEventListener("playing", () => {
      if (this.bufferStartTs === null) return;
      const duration_ms = Date.now() - this.bufferStartTs;
      this.bufferStartTs = null;
      this.enqueue({
        event: "buffer_end",
        payload: { duration_ms, quality: this.currentQuality },
      });
    });
  }

  /**
   * Voluntary stop — flushes whatever is buffered.
   */
  async stop(): Promise<void> {
    this.enqueue({
      event: "session_end",
      payload: { duration_ms: Date.now() - this.sessionStartTs },
    });
    if (this.flushTimer !== null) window.clearInterval(this.flushTimer);
    await this.flush();
  }

  private enqueue(ev: TelemetryEvent): void {
    const msg: OutgoingMessage = {
      customerId: this.cfg.customerId,
      contentId: this.cfg.contentId,
      clientId: this.cfg.clientId,
      timestampInfo: { agent: Date.now() },
      event: ev.event,
      payload: ev.payload as Record<string, unknown>,
    };
    if (this.cfg.debug) {
      // eslint-disable-next-line no-console
      console.debug("[HiveCollector]", msg.event, msg.payload);
    }
    this.buffer.push(msg);
    if (this.buffer.length >= this.cfg.maxBufferSize) {
      void this.flush();
    }
  }

  private async flush(): Promise<void> {
    if (this.buffer.length === 0) return;
    const batch = this.buffer.splice(0, this.buffer.length);

    let attempt = 0;
    while (attempt < 3) {
      try {
        const res = await fetch(`${this.cfg.ingestUrl}/v1/batch`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(batch),
          keepalive: true,
        });
        if (res.ok) return;
      } catch {
        // fall through to retry
      }
      attempt += 1;
      await new Promise((r) => setTimeout(r, 250 * 2 ** attempt));
    }
    this.droppedBatches += 1;
    // Best-effort: surface dropped count on next successful flush.
    console.warn(
      `[HiveCollector] dropped ${batch.length} events (total dropped batches: ${this.droppedBatches})`,
    );
  }

  /** Synchronous flush via sendBeacon, used on page unload. */
  private flushBeacon(): void {
    if (this.buffer.length === 0) return;
    const batch = this.buffer.splice(0, this.buffer.length);
    const body = new Blob([JSON.stringify(batch)], { type: "application/json" });
    navigator.sendBeacon(`${this.cfg.ingestUrl}/v1/batch`, body);
  }
}
