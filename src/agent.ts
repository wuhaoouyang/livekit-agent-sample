// SPDX-FileCopyrightText: 2024 LiveKit, Inc.
// SPDX-License-Identifier: Apache-2.0
import {
  type JobContext,
  JobRequest,
  WorkerOptions,
  WorkerPermissions,
  cli,
  defineAgent,
  initializeLogger,
  AsyncIterableQueue,
  stt as STT,
  tts as TTS,
} from '@livekit/agents';
import {
  AudioSource,
  AudioStream,
  AudioResampler,
  AudioResamplerQuality,
  LocalAudioTrack,
  Room,
  RoomEvent,
  Track,
  TrackPublication,
  Participant,
  TrackPublishOptions,
  TrackSource,
} from '@livekit/rtc-node';
import { TrackSource as TS } from '@livekit/protocol';
import { fileURLToPath } from 'node:url';
import dotenvFlow from 'dotenv-flow';
import consoleStamp from 'console-stamp';
import OpenAI from 'openai';
import { randomUUID } from 'crypto';
import { STT as OpenAISTT } from './openai/stt.js';
import { TTS as ElevenlabsTTS } from './elevenlabs/tts.js';
import { VAD } from './vad/vad.js';
import { AvatarSession } from './avatar/AvatarSession.js';
import { DataStreamAudioOutput } from './avatar/DataStreamAudioOutput.js';

dotenvFlow.config();
// @ts-ignore ts(2349)
consoleStamp(console, {
  format: ':date(yyyy/mm/dd HH:MM:ss.l)',
});

// Message types for TTS agent
enum MessageType {
  Signal = 'activity_signal',
  Message = 'message',
}

enum SubTypeSignal {
  StreamStart = 'stream_message_start',
  StreamEnd = 'stream_message_end',
  StreamInterrupt = 'interrupt_ai_speaking',
}

enum SubTypeMessage {
  ChunkText = 'stream_message_chunk',
}

enum SenderType {
  Bot = 'bot',
  User = 'user',
}

interface IMessage {
  type: MessageType;
  contents: IContent[];
  sender: ISender;
}

interface IContent {
  subtype: SubTypeSignal | SubTypeMessage;
  payload: any;
}

interface ISender {
  type: SenderType;
}

interface RoomMeta {
  chatRoomId?: string;
  interactionMode?: string;
  avatarProvider?: string;
}

function sleep(ms: number) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function isAgentParticipant(participant: Participant): boolean {
  return participant.identity.includes('avatar') || participant.identity.includes('agent');
}

const agentName = 'sample-agent';

export default defineAgent({
  prewarm: () => {
    initializeLogger({ pretty: true });
  },
  entry: async (ctx: JobContext) => {
    try {
      await ctx.connect();
      console.log('Starting minimal sample agent with OpenAI STT/Chat and ElevenLabs TTS');
      console.log('room meta:', ctx.room.metadata);
    } catch (err) {
      console.error({ err }, 'Failed to connect agent to LiveKit room');
    }

    const interactionMode = 'video'
    const avatarProvider = 'beyond';

    console.log('Interaction mode:', interactionMode, '| Avatar provider:', avatarProvider);

    // Initialize OpenAI client for chat completions
    const openai = new OpenAI({
      apiKey: process.env.OPENAI_API_KEY?.trim(),
    });

    // Conversation history
    const conversationHistory: Array<{ role: 'system' | 'user' | 'assistant'; content: string }> =
      [{ role: 'system', content: 'You are a helpful assistant.' }];

    // Message stream to feed TTS agent
    const messageStream = new AsyncIterableQueue<any>();

    // STT setup
    const stt = new OpenAISTT({
      language: 'en',
      detectLanguage: false,
      model: 'gpt-4o-transcribe',
    });

    // TTS setup
    const audioSource = new AudioSource(24000, 1);
    const track = LocalAudioTrack.createAudioTrack('sample-agent-mic', audioSource);
    const avatarSession = new AvatarSession(avatarProvider);
    const isVideo = interactionMode === 'video';
    let avatarSource: DataStreamAudioOutput;

    const tts = new ElevenlabsTTS({
      apiKey: process.env.ELEVEN_API_KEY?.trim() || '',
      voice: {
        id: 'cgSgspJ2msm6clMCkdW9',
        name: 'Hilary',
        category: 'conversational',
        settings: {
          stability: 0.4,
          similarity_boost: 0.75,
          style: 0.0,
          use_speaker_boost: true,
        },
      },
      modelID: 'eleven_flash_v2_5',
      encoding: 'pcm_24000',
    });

    const ttsStream = tts.stream();

    // State management
    let isUserSpeaking = false;
    let skipped = false;
    let currentStreamId: string | null = null;
    const messageQueue = new Set<string>();
    const trackSubscribed = new Map<string, () => void>();

    const setUserSpeaking = (speaking: boolean) => {
      isUserSpeaking = speaking;
    };

    const interrupt = () => {
      console.log('Interrupting TTS', messageQueue);
      messageQueue.clear();
      if (avatarSession) {
        avatarSession.interrupt();
      }
    };

    // Handle OpenAI chat response
    const handleUserTranscript = async (userText: string) => {
      console.log('User transcript:', userText);

      conversationHistory.push({ role: 'user', content: userText });

      try {
        const completion = await openai.chat.completions.create({
          model: 'gpt-4o',
          messages: conversationHistory,
          stream: true,
        });

        const streamMessageId = randomUUID();

        // Send stream start signal
        messageStream.put({
          data: [
            {
              type: MessageType.Message,
              contents: [
                {
                  subtype: SubTypeSignal.StreamStart,
                  payload: { stream_message_id: streamMessageId },
                },
              ],
              sender: { type: SenderType.Bot },
            },
          ],
        });

        let fullResponse = '';

        for await (const chunk of completion) {
          const content = chunk.choices[0]?.delta?.content || '';
          if (content) {
            fullResponse += content;

            messageStream.put({
              data: [
                {
                  type: MessageType.Message,
                  contents: [
                    {
                      subtype: SubTypeMessage.ChunkText,
                      payload: {
                        text: content,
                        stream_message_id: streamMessageId,
                      },
                    },
                  ],
                  sender: { type: SenderType.Bot },
                },
              ],
            });
          }
        }

        conversationHistory.push({ role: 'assistant', content: fullResponse });

        // Send stream end signal
        messageStream.put({
          data: [
            {
              type: MessageType.Message,
              contents: [
                {
                  subtype: SubTypeSignal.StreamEnd,
                  payload: { stream_message_id: streamMessageId },
                },
              ],
              sender: { type: SenderType.Bot },
            },
          ],
        });
      } catch (error) {
        console.error('OpenAI API error:', error);
      }
    };

    // STT transcription
    const transcribeTrack = async (
      track: Track,
      trackPublication: TrackPublication,
      participant: Participant,
    ) => {
      console.log('Start transcribing track:', track.sid);
      const audioStream = new AudioStream(track);

      const vad = await VAD.load({
        minSpeechDuration: 150,
        minSilenceDuration: 600,
        prefixPaddingDuration: 200,
      });

      const sttStream = new STT.StreamAdapter(stt, vad).stream();
      const resampler = new AudioResampler(48000, 16000, 1, AudioResamplerQuality.HIGH);

      let stopped = false;

      const sendTask = async () => {
        try {
          for await (const event of audioStream) {
            if (stopped) break;
            const downsampled = resampler.push(event);
            for (const f of downsampled) {
              sttStream.pushFrame(f);
            }
          }
        } catch (error) {
          console.error('STT send task error:', error);
        }
      };

      const recvTask = async () => {
        try {
          for await (const event of sttStream) {
            if (stopped) break;

            if (event.type === STT.SpeechEventType.START_OF_SPEECH) {
              setUserSpeaking(true);
              interrupt();
            }

            if (event.type === STT.SpeechEventType.END_OF_SPEECH) {
              setUserSpeaking(false);
            }

            if (event.type === STT.SpeechEventType.FINAL_TRANSCRIPT) {
              const transcriptText = event.alternatives?.[0]?.text || '';
              await handleUserTranscript(transcriptText);
            }
          }
        } catch (error) {
          console.error('STT receive task error:', error);
        } finally {
          sttStream.close();
        }
      };

      Promise.all([sendTask(), recvTask()]).catch(console.error);

      return {
        stop: () => {
          console.log('Stop transcribing:', track.sid);
          stopped = true;
        },
      };
    };

    // TTS message handling
    const onReceiveMsg = async (data: any) => {
      const messageList = data.data as IMessage[];

      const startStreamMessage = messageList
        .flatMap((msg) => msg.contents)
        .find((content) => content.subtype === SubTypeSignal.StreamStart);
      if (startStreamMessage) {
        currentStreamId = startStreamMessage.payload?.stream_message_id;
        console.log('Got new stream:', currentStreamId);
        ttsStream.updateSegmentID(currentStreamId);
      }

      const endStreamMessage = messageList
        .flatMap((msg) => msg.contents)
        .find((content) => content.subtype === SubTypeSignal.StreamEnd);
      if (endStreamMessage) {
        console.log('Stream flush');
        if (!isUserSpeaking) {
          messageQueue.add(currentStreamId!);
        }
        ttsStream.flush();
      }

      const interruptionStreamMessage = messageList
        .flatMap((msg) => msg.contents)
        .find((content) => content.subtype === SubTypeSignal.StreamInterrupt);
      if (interruptionStreamMessage) {
        interrupt();
      }

      const contents = messageList
        .flatMap((msg) => msg.contents)
        .filter(
          (item) =>
            item.subtype === SubTypeMessage.ChunkText &&
            item.payload?.stream_message_id === currentStreamId,
        );
      if (contents) {
        contents.forEach((item) => {
          console.log(`Play message: ${item.payload.text} stream_id: ${currentStreamId}`);
          ttsStream.pushText(item.payload.text);
        });
      }
    };

    // TTS input runner
    const inputRunner = async () => {
      for await (const data of messageStream) {
        onReceiveMsg(data);
      }
    };

    // TTS output runner
    const outputRunner = async () => {
      for await (const audio of ttsStream) {
        if (audio !== TTS.SynthesizeStream.END_OF_STREAM) {
          if (!messageQueue.has(audio.segmentId)) {
            skipped = true;
            continue;
          }

          if (skipped) {
            await sleep(200);
            skipped = false;
          }

          if (isVideo) {
            console.log('playing', audio.segmentId);
            await avatarSource.captureFrame(audio.frame);
          } else {
            await audioSource.captureFrame(audio.frame);
          }
        } else {
          if (isVideo) {
            avatarSource.close();
          }
        }
      }
    };

    // Start TTS
    const startTts = async () => {
      if (isVideo) {
        avatarSource = await avatarSession.start(ctx.room);
        await avatarSource.start();
      } else {
        const options = new TrackPublishOptions();
        options.source = TrackSource.SOURCE_MICROPHONE;
        await ctx.room.localParticipant?.publishTrack(track, options);
      }

      inputRunner().catch(console.error);
      outputRunner().catch(console.error);
    };

    // Subscribe to user audio tracks
    ctx.room.on(
      RoomEvent.TrackSubscribed,
      async (track: Track, trackPublication: TrackPublication, participant: Participant) => {
        console.log('Track subscribed:', track.sid, participant.identity);

        if (trackSubscribed.get(track.sid)) return;
        if (isAgentParticipant(participant)) return;

        if (trackPublication.source === TrackSource.SOURCE_MICROPHONE) {
          const { stop } = await transcribeTrack(track, trackPublication, participant);
          trackSubscribed.set(track.sid, stop);
        }
      },
    );

    ctx.room.on(RoomEvent.TrackUnsubscribed, (track) => {
      trackSubscribed.get(track.sid)?.();
      trackSubscribed.delete(track.sid);

      setTimeout(() => {
        const nonAgentParticipants = Array.from(ctx.room.remoteParticipants.values()).filter(
          (p) => !isAgentParticipant(p),
        );
        if (nonAgentParticipants.length === 0) {
          ctx.shutdown();
        }
      }, 20 * 1000);
    });

    ctx.room.on(RoomEvent.Disconnected, (reason) => {
      console.log('Room disconnected:', reason);
    });

    ctx.addShutdownCallback(async () => {
      console.log('Shutting down agent');
      try {
        ttsStream.close();
        if (isVideo) {
          await avatarSession.end();
        } else {
          await audioSource.close();
        }
      } catch (error) {
        console.error('Error during shutdown:', error);
      }
    });

    await startTts();
  },
});

async function requestFunc(job: JobRequest) {
  try {
    console.log('Job request received with meta', job.job.metadata);
    await job.accept(agentName);
  } catch (error) {
    console.error('Error accepting job:', error);
  }
}

cli.runApp(
  new WorkerOptions({
    agentName: agentName,
    agent: fileURLToPath(import.meta.url),
    requestFunc,
    permissions: new WorkerPermissions(true, true, true, true, [TS.MICROPHONE], false),
  }),
);
