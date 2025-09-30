// SPDX-FileCopyrightText: 2024 LiveKit, Inc.
//
// SPDX-License-Identifier: Apache-2.0
import {
  type AudioBuffer,
  AudioByteStream,
  AudioEnergyFilter,
  Future,
  log,
  mergeFrames,
  stt,
} from "@livekit/agents";
import type { AudioFrame } from "@livekit/rtc-node";
import * as fs from "fs";
import { SubSTT } from "../racing/stt.js";
import * as base64 from "base64-js";
import { createWav } from "../utils/createWav.js";
import { ElevenLabsClient } from "@elevenlabs/elevenlabs-js";

export interface STTOptions {
  apiKey?: string;
  language?: string;
  model?: "scribe_v1" | "scribe_v1_experimental";
}

const defaultSTTOptions: STTOptions = {
  apiKey: process.env.ELEVEN_API_KEY,
  language: "en",
  model: "scribe_v1",
};

export class STT extends stt.STT implements SubSTT {
  #opts: STTOptions;
  #logger = log();
  #client: ElevenLabsClient;
  label = "elevenlabs.STT";

  constructor(opts: Partial<STTOptions> = defaultSTTOptions) {
    super({
      streaming: false,
      interimResults: false,
    });
    if (opts.apiKey === undefined && defaultSTTOptions.apiKey === undefined) {
      throw new Error(
        "Elevenlabs API key is required, whether as an argument or as $ELEVEN_API_KEY"
      );
    }

    this.#client = new ElevenLabsClient({ apiKey: opts.apiKey });
    this.#opts = { ...defaultSTTOptions, ...opts };
  }

  #createWav(frame: AudioFrame): Buffer {
    return createWav(frame);
  }

  async _recognize(buffer: AudioBuffer): Promise<stt.SpeechEvent> {
    const config = this.#opts;
    buffer = mergeFrames(buffer);
    const file = new File([this.#createWav(buffer)], "audio.wav", {
      type: "audio/wav",
    });
    // fs.writeFileSync(`${Date.now()}.wav`, Buffer.from(await file.bytes()));
    const response = await this.#client.speechToText.convert(
      {
        file: file,
        modelId: config.model,
        tagAudioEvents: false,
        languageCode: config.language,
        diarize: false,
      },
      { apiKey: config.apiKey, timeoutInSeconds: 10 }
    );

    const transcription = response.text;

    console.log("get result from Elevenlabs")
    return {
      type: stt.SpeechEventType.FINAL_TRANSCRIPT,
      alternatives: [
        {
          text: transcription,
          language: config.language,
          startTime: 0,
          endTime: 0,
          confidence: response.languageProbability,
        },
      ],
    };
  }

  parallelRecognize(buffer: AudioBuffer): Promise<stt.SpeechEvent> {
    return this._recognize(buffer);
  }

  updateOptions(opts: Partial<STTOptions>) {
    this.#opts = { ...this.#opts, ...opts };
  }

  stream(): stt.SpeechStream {
    throw new Error("Method not implemented.");
  }
}
