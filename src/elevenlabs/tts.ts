// SPDX-FileCopyrightText: 2024 LiveKit, Inc.
//
// SPDX-License-Identifier: Apache-2.0
import { AsyncIterableQueue, AudioByteStream, log, tokenize, tts } from '@livekit/agents';
import { SynthesizeStream } from '@livekit/agents-plugin-elevenlabs';
import { AudioFrame } from '@livekit/rtc-node';
import { randomUUID } from 'node:crypto';
import { URL } from 'node:url';
import { type RawData, WebSocket } from 'ws';
// import type { TTSEncoding, TTSModels } from './models.js';

type Voice = {
  id: string;
  name: string;
  category: string;
  settings?: VoiceSettings;
};

type VoiceSettings = {
  stability: number; // 0..1
  similarity_boost: number; // 0..1
  style?: number; // 0..1
  use_speaker_boost: boolean;
};

const DEFAULT_VOICE: Voice = {
  id: 'EXAVITQu4vr4xnSDxMaL',
  name: 'Bella',
  category: 'premade',
  settings: {
    stability: 0.7,
    similarity_boost: 0.5,
    style: 0.0,
    use_speaker_boost: true,
  },
};

const API_BASE_URL_V1 = 'https://api.elevenlabs.io/v1/';
const AUTHORIZATION_HEADER = 'xi-api-key';

export interface TTSOptions {
  apiKey?: string;
  voice: Voice;
  modelID: string;
  languageCode?: string;
  baseURL: string;
  encoding: string;
  streamingLatency: number;
  wordTokenizer: tokenize.WordTokenizer;
  chunkLengthSchedule: number[];
  enableSsmlParsing: boolean;
  responseTimeout: number;
}

const defaultTTSOptions: TTSOptions = {
  apiKey: process.env.ELEVEN_API_KEY,
  voice: DEFAULT_VOICE,
  modelID: 'eleven_flash_v2_5',
  baseURL: API_BASE_URL_V1,
  encoding: 'pcm_22050',
  streamingLatency: 3,
  wordTokenizer: new tokenize.basic.WordTokenizer(false),
  chunkLengthSchedule: [],
  enableSsmlParsing: false,
  responseTimeout: 5 * 1000,
};

export class TTS extends tts.TTS {
  #opts: TTSOptions;
  label = 'elevenlabs.TTS';

  constructor(opts: Partial<TTSOptions> = {}) {
    super(sampleRateFromFormat(opts.encoding || defaultTTSOptions.encoding), 1, {
      streaming: true,
    });

    this.#opts = {
      ...defaultTTSOptions,
      ...opts,
    };

    if (this.#opts.apiKey === undefined) {
      throw new Error(
        'ElevenLabs API key is required, whether as an argument or as $ELEVEN_API_KEY',
      );
    }
  }

  async listVoices(): Promise<Voice[]> {
    return fetch(this.#opts.baseURL + '/voices', {
      headers: {
        [AUTHORIZATION_HEADER]: this.#opts.apiKey,
      },
    })
      .then((data) => data.json())
      .then((data) => {
        const voices: Voice[] = [];
        for (const voice of (
          data as {
            voices: { voice_id: string; name: string; category: string }[];
          }
        ).voices) {
          voices.push({
            id: voice.voice_id,
            name: voice.name,
            category: voice.category,
            settings: undefined,
          });
        }
        return voices;
      });
  }

  synthesize(): tts.ChunkedStream {
    throw new Error('Chunked responses are not supported on ElevenLabs TTS');
  }

  stream(): SynthesizeStreamTTS {
    return new SynthesizeStreamTTS(this, this.#opts);
  }
}

export class SynthesizeStreamTTS extends tts.SynthesizeStream {
  #opts: TTSOptions;
  #logger = log();
  #segmentId: string = randomUUID();
  label = 'elevenlabs.SynthesizeStream';
  readonly streamURL: URL;

  constructor(tts: TTS, opts: TTSOptions) {
    super(tts);
    this.#opts = opts;
    this.closed = false;

    // add trailing slash to URL if needed
    const baseURL = opts.baseURL + (opts.baseURL.endsWith('/') ? '' : '/');

    this.streamURL = new URL(`text-to-speech/${opts.voice.id}/stream-input`, baseURL);
    const params = {
      model_id: opts.modelID,
      output_format: opts.encoding,
      optimize_streaming_latency: `${opts.streamingLatency}`,
      enable_ssml_parsing: `${opts.enableSsmlParsing}`,
      ...(opts.languageCode && { language_code: opts.languageCode }),
    };
    Object.entries(params).forEach(([k, v]) => this.streamURL.searchParams.append(k, v));
    this.streamURL.protocol = this.streamURL.protocol.replace('http', 'ws');

    this.#run();
  }

  updateSegmentID = (segmentId: string) => {
    this.#segmentId = segmentId;
  };

  async #run() {
    const segments = new AsyncIterableQueue<{stream:tokenize.WordStream, streamId: string}>();

    const tokenizeInput = async () => {
      let stream: tokenize.WordStream | null = null;
      for await (const text of this.input) {
        if (text === SynthesizeStream.FLUSH_SENTINEL) {
          stream?.endInput();
          stream = null;
        } else {
          if (!stream) {
            stream = this.#opts.wordTokenizer.stream();
            segments.put({stream, streamId: this.#segmentId});
          }
          stream.pushText(text);
        }
      }
      segments.close();
    };

    const runStream = async () => {
      for await (const seg of segments) {
        await this.#runWS(seg.stream, seg.streamId);
        this.queue.put(SynthesizeStream.END_OF_STREAM);
      }
    };

    await Promise.all([tokenizeInput(), runStream()]);
    this.close();
  }

  async #runWS(stream: tokenize.WordStream, segmentId: string, maxRetry = 3) {
    let retries = 0;
    let ws: WebSocket;
    const requestId = randomUUID();
    while (true) {
      ws = new WebSocket(this.streamURL, {
        headers: { [AUTHORIZATION_HEADER]: this.#opts.apiKey },
      });

      try {
        await new Promise((resolve, reject) => {
          ws.on('open', resolve);
          ws.on('error', (error) => reject(error));
          ws.on('close', (code) => reject(`WebSocket returned ${code}`));
        });
        break;
      } catch (e) {
        if (retries >= maxRetry) {
          throw new Error(`failed to connect to ElevenLabs after ${retries} attempts: ${e}`);
        }

        const delay = Math.min(retries * 5, 5);
        retries++;

        this.#logger.warn(
          `failed to connect to ElevenLabs, retrying in ${delay} seconds: ${e} (${retries}/${maxRetry})`,
        );
        await new Promise((resolve) => setTimeout(resolve, delay * 1000));
      }
    }

    ws.send(
      JSON.stringify({
        text: ' ',
        voice_settings: this.#opts.voice.settings,
        try_trigger_generation: true,
        chunk_length_schedule: this.#opts.chunkLengthSchedule,
      }),
    );
    let eosSent = false;

    const sendTask = async () => {
      let xmlContent: string[] = [];
      for await (const data of stream) {
        let text = data.token;

        if ((this.#opts.enableSsmlParsing && text.startsWith('<phoneme')) || xmlContent.length) {
          xmlContent.push(text);
          if (text.indexOf('</phoneme>') !== -1) {
            text = xmlContent.join(' ');
            xmlContent = [];
          } else {
            continue;
          }
        }

        ws.send(JSON.stringify({ text: text + ' ', try_trigger_generation: false }));
      }

      if (xmlContent.length) {
        this.#logger.warn('ElevenLabs stream ended with incomplete XML content');
      }

      ws.send(JSON.stringify({ text: '' }));
      eosSent = true;
    };

    // let lastFrame: AudioFrame | undefined;
    const sendLastFrame = (segmentId: string, frame: AudioFrame | undefined, final: boolean) => {
      if (frame) {
        this.queue.put({ requestId, segmentId, frame, final });
      }
    };

    const handleSegmentCompletion = (bstream, segmentId) => {
      const frames = bstream.flush();
      for (let i = 0; i < frames.length - 1; i++) {
        sendLastFrame(segmentId, frames[i], false);
      }
      if (frames.length > 0) {
        sendLastFrame(segmentId, frames[frames.length - 1], true);
      }
      this.queue.put(SynthesizeStream.END_OF_STREAM);
      // ws.close();
    };

    const listenTask = async () => {
      const bstream = new AudioByteStream(sampleRateFromFormat(this.#opts.encoding), 1);
      let isSegmentCompleted = false;

      let streamIdx = 0;
      // Loop runs after ws.close (async) when no more messages, so add isSegmentCompleted
      while (!this.closed && !isSegmentCompleted) {
        let timeoutId: NodeJS.Timeout | undefined;
        // Can be used to retry after a timeout, so the AI continues speaking from where it left off
        streamIdx++;
        try {
          await Promise.race([
            new Promise<RawData>((resolve, reject) => {
              ws.removeAllListeners();
              ws.on('message', (data) => resolve(data));
              // simulate timeout
              // ws.on('message', (data) => {
              //   console.log(`Received message for segment_id: ${segmentId} on stream ${streamIdx}`);
              //   // Remove listener immediately to prevent multiple calls
              //   ws.removeAllListeners();
              //   if (streamIdx > 2) {
              //     console.log('🐌 Simulating slow network...');
              //     setTimeout(() => resolve(data), 5000);
              //   } else {
              //     console.log('✅ Resolving immediately');
              //     resolve(data);
              //   }
              // });
              ws.on('close', (code, reason) => {
                if (!eosSent) {
                  this.#logger.error(`WebSocket closed(eosSent) with code ${code} and: ${reason}`);
                  reject();
                } else if (code === 1000) {
                  handleSegmentCompletion(bstream, segmentId);
                  resolve(null);
                } else {
                  handleSegmentCompletion(bstream, segmentId);
                  reject(new Error(`WebSocket closed with code: ${code} ${reason}`));
                }
              });
            }),
            new Promise<never>((_, reject) => {
              const timeoutMs = this.#opts.responseTimeout || 5000;
              timeoutId = setTimeout(() => {
                ws.close();
                this.#logger.warn(`Timeout waiting for response, for segment_id: ${segmentId}`);
                reject(new Error(`ElevenLabs timeout - no response after ${timeoutMs}ms`));
              }, timeoutMs);
            }),
          ]).then((msg) => {
            if (timeoutId) clearTimeout(timeoutId);
            if (msg === null) {
              isSegmentCompleted = true;
              return;
            }
            const json = JSON.parse(msg.toString());
            if ('audio' in json && json.audio !== null && typeof json.audio === 'string') {
              const data = new Int8Array(Buffer.from(json.audio, 'base64'));
              for (const frame of bstream.write(data)) {
                sendLastFrame(segmentId, frame, false);
              }
            } else if (json.isFinal) {
              // this.#logger.info(`receive final`);
            } else if (json.isFinal === undefined) {
              this.#logger.error(
                `ElevenLabs processing failed - received isFinal=undefined for segment_id: ${segmentId}`,
              );
            } else {
              this.#logger.warn(
                `Unknown message format for segment_id: ${segmentId}: ${JSON.stringify(json)}`,
              );
            }
          });
        } catch (error) {
          if (timeoutId) {
            clearTimeout(timeoutId);
            // this.#logger.info(`clear timeoutId: ${timeoutId}`);
          }
          if (error.message.includes('timeout')) {
            this.#logger.error(
              `Timeout detected for segment_id: ${segmentId} track_id: ${streamIdx}. reason ${error.message}`,
            );
          } else {
            this.#logger.error(`listenTask error for segment_id: ${segmentId}: ${error.message}`);
          }
          break;
        }
      }
    };

    await Promise.all([sendTask(), listenTask()]);
  }
}

const sampleRateFromFormat = (encoding: string): number => {
  return Number(encoding.split('_')[1]);
};
