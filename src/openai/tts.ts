// SPDX-FileCopyrightText: 2024 LiveKit, Inc.
//
// SPDX-License-Identifier: Apache-2.0
import {
  AsyncIterableQueue,
  AudioByteStream,
  log,
  tokenize,
  tts,
} from "@livekit/agents";
import type { AudioFrame } from "@livekit/rtc-node";
import { randomUUID } from "node:crypto";
import { URL } from "node:url";
import fs from "fs";
import path from "path";
import OpenAI from "openai";
import { playAudio } from "openai/helpers/audio";

const NUM_CHANNELS = 1;
const BUFFERED_WORDS_COUNT = 8;

export interface TTSOptions {
  apiKey?: string;
  voice:
    | (string & {})
    | "alloy"
    | "ash"
    | "ballad"
    | "coral"
    | "echo"
    | "fable"
    | "onyx"
    | "nova"
    | "sage"
    | "shimmer"
    | "verse";
  model: "tts-1" | "tts-1-hd" | "gpt-4o-mini-tts";
  prompt?: string;
  sampleRate?: number;
  speed?: number;
}

const defaultTTSOptions: TTSOptions = {
  apiKey: process.env.OPENAI_API_KEY,
  voice: "coral",
  model: "gpt-4o-mini-tts",
  prompt:
    "Speak in a nuetral soothing tone with sympathy as a personal assistant.",
  sampleRate: 24000,
  speed: 1.2,
};

export class TTS extends tts.TTS {
  #opts: TTSOptions;
  label = "openai.TTS";

  constructor(opts: Partial<TTSOptions> = {}) {
    super(opts.sampleRate, NUM_CHANNELS, {
      streaming: false,
    });

    this.#opts = {
      ...defaultTTSOptions,
      ...opts,
    };

    if (this.#opts.apiKey === undefined) {
      throw new Error(
        "OpenAI ElevenLabs API key is required, whether as an argument or as $ELEVEN_API_KEY"
      );
    }
  }

  synthesize(text: string): tts.ChunkedStream {
    return new ChunkedStream(this, text, this.#opts);
  }

  stream(): tts.SynthesizeStream {
    throw new Error("not implemented");
  }
}

export class ChunkedStream extends tts.ChunkedStream {
  label = "openai.ChunkedStream";
  #openai = new OpenAI();
  #opts: TTSOptions;
  #text: string;

  constructor(tts: TTS, text: string, opts: TTSOptions) {
    super(text, tts);
    this.#text = text;
    this.#opts = opts;
    this.#run();
  }

  async #run() {
    const requestId = randomUUID();
    const bstream = new AudioByteStream(this.#opts.sampleRate, NUM_CHANNELS);

    const data = await this.#openai.audio.speech.create({
      model: "gpt-4o-mini-tts",
      voice: "coral",
      input: this.#text,
      instructions: this.#opts.prompt,
      response_format: "pcm", // 24kHz (16-bit signed, low-endian),
    });
    for (const frame of bstream.write(await data.bytes())) {
      this.queue.put({
        requestId,
        frame,
        final: false,
        segmentId: requestId,
      });
    }
  }
}
