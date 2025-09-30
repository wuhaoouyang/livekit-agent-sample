import {
  type AudioBuffer,
  AudioByteStream,
  AudioEnergyFilter,
  mergeFrames,
  stt,
  log,
  Future,
} from '@livekit/agents';
import type { AudioFrame } from '@livekit/rtc-node';
import { OpenAI } from 'openai';
import { type RawData, WebSocket } from 'ws';
import { createWav } from '../utils/createWav.js';
import { SubSTT } from '../racing/stt.js';
import * as fs from 'fs';

export interface STTOptions {
  apiKey?: string;
  language: string;
  prompt?: string;
  detectLanguage: boolean;
  model: 'whisper-1' | 'gpt-4o-transcribe' | string;
  baseURL?: string;
  client?: OpenAI;
  sampleRate?: number;
  numChannels?: number;
}

const defaultSTTOptions: STTOptions = {
  apiKey: process.env.OPENAI_API_KEY,
  language: 'en',
  detectLanguage: false,
  model: 'whisper-1',
  sampleRate: 16000,
  numChannels: 1,
};

export class STT extends stt.STT implements SubSTT {
  #opts: STTOptions;
  #client: OpenAI;
  label = 'openai.STT';

  /**
   * Create a new instance of OpenAI STT.
   *
   * @remarks
   * `apiKey` must be set to your OpenAI API key, either using the argument or by setting the
   * `OPENAI_API_KEY` environmental variable.
   */
  constructor(opts: Partial<STTOptions> = defaultSTTOptions) {
    super({ streaming: true, interimResults: false });

    this.#opts = { ...defaultSTTOptions, ...opts };
    if (this.#opts.apiKey === undefined) {
      throw new Error('OpenAI API key is required, whether as an argument or as $OPENAI_API_KEY');
    }

    this.#client =
      this.#opts.client ||
      new OpenAI({
        baseURL: opts.baseURL,
        apiKey: opts.apiKey,
      });
  }

  updateOptions(opts: Partial<STTOptions>) {
    this.#opts = { ...this.#opts, ...opts };
  }

  #sanitizeOptions(language?: string): STTOptions {
    if (language) {
      return { ...this.#opts, language };
    } else {
      return this.#opts;
    }
  }

  #createWav(frame: AudioFrame): Buffer {
    return createWav(frame);
  }

  async _recognize(buffer: AudioBuffer, language?: string): Promise<stt.SpeechEvent> {
    const config = this.#sanitizeOptions(language);
    buffer = mergeFrames(buffer);
    const file = new File([this.#createWav(buffer)], 'audio.wav', { type: 'audio/wav' });
    fs.writeFileSync(`${Date.now()}.wav`, Buffer.from(await file.bytes()));
    const resp = await this.#client.audio.transcriptions.create({
      file,
      model: this.#opts.model,
      language: config.language,
      prompt: config.prompt,
      response_format: 'json',
    });

    return {
      type: stt.SpeechEventType.FINAL_TRANSCRIPT,
      alternatives: [
        {
          text: resp.text || '',
          language: language || '',
          startTime: 0,
          endTime: 0,
          confidence: 0,
        },
      ],
    };
  }

  parallelRecognize(buffer: AudioBuffer): Promise<stt.SpeechEvent> {
    return this._recognize(buffer);
  }

  /** This method throws an error; streaming is unsupported on OpenAI STT. */
  stream(): stt.SpeechStream {
    return new SpeechStream(this, this.#opts);
  }
}

export class SpeechStream extends stt.SpeechStream {
  #opts: STTOptions;
  #audioEnergyFilter: AudioEnergyFilter;
  #speaking = false;
  #resetWS = new Future();
  label = 'openai.SpeechStream';

  constructor(stt: STT, opts: STTOptions) {
    super(stt);
    this.#opts = opts;
    this.closed = false;
    this.#audioEnergyFilter = new AudioEnergyFilter();

    this.#run();
  }

  async #run(maxRetry = 5) {
    let retries = 0;
    let ws: WebSocket;
    while (!this.input.closed) {
      ws = new WebSocket(`wss://api.openai.com/v1/realtime?intent=transcription`, {
        headers: { Authorization: `Bearer ${this.#opts.apiKey}`, 'OpenAI-Beta': 'realtime=v1' },
      });

      try {
        await new Promise((resolve, reject) => {
          ws.on('open', resolve);
          ws.on('error', (error) => reject(error));
          ws.on('close', (code) => reject(`WebSocket returned ${code}`));
        });

        await this.#runWS(ws);
      } catch (e) {
        if (retries >= maxRetry) {
          throw new Error(`failed to connect to OpenAi after ${retries} attempts: ${e}`);
        }

        const delay = Math.min(retries * 5, 10);
        retries++;

        console.warn(
          `failed to connect to OpenAi, retrying in ${delay} seconds: ${e} (${retries}/${maxRetry})`,
        );
        await new Promise((resolve) => setTimeout(resolve, delay * 1000));
      }
    }

    this.closed = true;
  }

  updateOptions(opts: Partial<STTOptions>) {
    this.#opts = { ...this.#opts, ...opts };
    this.#resetWS.resolve();
  }

  async #runWS(ws: WebSocket) {
    this.#resetWS = new Future();
    let closing = false;

    const sendTask = async () => {
      const samples100Ms = Math.floor(this.#opts.sampleRate / 10);
      const stream = new AudioByteStream(
        this.#opts.sampleRate,
        this.#opts.numChannels,
        samples100Ms,
      );

      ws.send(
        JSON.stringify({
          type: 'transcription_session.update',
          session: {
            input_audio_format: 'pcm16',
            input_audio_transcription: {
              model: this.#opts.model,
              prompt: this.#opts.prompt,
              language: this.#opts.language,
            },
            turn_detection: {
              type: 'server_vad',
              threshold: 0.5,
              prefix_padding_ms: 300,
              silence_duration_ms: 600,
            },
            input_audio_noise_reduction: {
              type: 'near_field',
            },
            include: ['item.input_audio_transcription.logprobs'],
          },
        }),
      );

      for await (const data of this.input) {
        let frames: AudioFrame[];
        if (data === SpeechStream.FLUSH_SENTINEL) {
          frames = stream.flush();
        } else if (
          data.sampleRate === this.#opts.sampleRate ||
          data.channels === this.#opts.numChannels
        ) {
          frames = stream.write(data.data.buffer);
        } else {
          throw new Error(`sample rate or channel count of frame does not match`);
        }

        for await (const frame of frames) {
          if (this.#audioEnergyFilter.pushFrame(frame)) {
            ws.send(
              JSON.stringify({
                type: 'input_audio_buffer.append',
                audio: Buffer.from(frame.data.buffer).toString('base64'),
              }),
            );
          }
        }
      }

      closing = true;
      ws.send(JSON.stringify({ type: 'CloseStream' }));
    };

    const wsMonitor = new Promise<void>((_, reject) =>
      ws.once('close', (code, reason) => {
        if (!closing) {
          console.error(`WebSocket closed with code ${code}: ${reason}`);
          reject();
        }
      }),
    );

    const listenTask = async () => {
      while (!this.closed && !closing) {
        try {
          await new Promise<RawData>((resolve) => {
            ws.once('message', (data) => resolve(data));
          }).then((msg) => {
            const json = JSON.parse(msg.toString());
            console.log(json);
            switch (json['type']) {
              case 'input_audio_buffer.speech_started': {
                if (this.#speaking) return;
                this.#speaking = true;
                this.queue.put({ type: stt.SpeechEventType.START_OF_SPEECH });
                break;
              }
              case 'input_audio_buffer.speech_started': {
                if (this.#speaking) {
                  this.#speaking = false;
                  this.queue.put({ type: stt.SpeechEventType.END_OF_SPEECH });
                }
                break;
              }
              case 'conversation.item.input_audio_transcription.completed': {
                this.queue.put({
                  type: stt.SpeechEventType.FINAL_TRANSCRIPT,
                  alternatives: [
                    {
                      language: this.#opts.language,
                      startTime: 0,
                      endTime: 0,
                      confidence: 1,
                      text: json.transcript,
                    },
                  ],
                });
                break;
              }
              default: {
                console.warn('received unexpected message from OpenAi', json);
                break;
              }
            }
          });
        } catch (error) {
          console.error(error);
          break;
        }
      }
    };

    await Promise.race([this.#resetWS.await, Promise.all([sendTask(), listenTask(), wsMonitor])]);
    closing = true;
    ws.close();
  }
}

const liveTranscriptionToSpeechData = (
  language: string,
  data: { [id: string]: any },
): stt.SpeechData[] => {
  console.log(data);
  return [];

  // return alts.map((alt) => ({
  //   language,
  //   startTime: alt['words'].length ? alt['words'][0]['start'] : 0,
  //   endTime: alt['words'].length ? alt['words'][alt['words'].length - 1]['end'] : 0,
  //   confidence: alt['confidence'],
  //   text: alt['transcript'],
  // }));
};
