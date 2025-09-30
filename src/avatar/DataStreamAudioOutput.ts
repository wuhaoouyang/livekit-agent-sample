import { Future } from '@livekit/agents';
import {
  AudioFrame,
  AudioResampler,
  AudioResamplerQuality,
  ByteStreamWriter,
  RemoteParticipant,
  RemoteTrackPublication,
  Room,
  RoomEvent,
  RpcInvocationData,
  TrackKind,
} from '@livekit/rtc-node';
import { nanoid } from 'nanoid';

const RPC_CLEAR_BUFFER = 'lk.clear_buffer';
const RPC_PLAYBACK_FINISHED = 'lk.playback_finished';
const AUDIO_STREAM_TOPIC = 'lk.audio_stream';

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitForParticipant(room: Room, identity: string) {
  if (!room.isConnected) {
    throw new Error('room is not connected');
  }

  const fut = new Future();

  const onParticipantConnected = (p: RemoteParticipant) => {
    if (!identity || p.identity == identity) {
      if (!fut.done) {
        fut.resolve();
      }
    }
  };

  room.on(RoomEvent.ParticipantConnected, onParticipantConnected);

  try {
    for (const p of room.remoteParticipants.values()) {
      onParticipantConnected(p);
      if (fut.done) break;
    }

    return await fut.await;
  } finally {
    room.off(RoomEvent.ParticipantConnected, onParticipantConnected);
  }
}

async function waitForTrackPublication(room: Room, identity: string, kind: TrackKind) {
  if (!room.isConnected) {
    throw new Error('room is not connected');
  }

  const fut = new Future();

  const onTrackPublished = (publiction: RemoteTrackPublication, participant: RemoteParticipant) => {
    if (fut.done) return;

    if (!identity || (participant.identity === identity && publiction.kind === kind)) {
      fut.resolve();
    }
  };

  room.on(RoomEvent.TrackPublished, onTrackPublished);

  try {
    for (const p of room.remoteParticipants.values()) {
      for (const publication of p.trackPublications.values()) {
        onTrackPublished(publication, p);
        if (fut.done) break;
      }
    }

    return await fut.await;
  } finally {
    room.off(RoomEvent.TrackPublished, onTrackPublished);
  }
}

export class DataStreamAudioOutput {
  private static playbackFinishedHandlers: Map<string, (data: RpcInvocationData) => string> =
    new Map();
  private static playbackFinishedRpcRegistered: boolean = false;

  #room: Room;
  #destinationIdentity: string;
  #sampleRate: number;

  #started = false;
  #roomConnectedFut: Future;
  #streamWriter: ByteStreamWriter;
  #pushedDuration = 0;

  constructor(room: Room, destinationIdentity: string, sampleRate: number) {
    this.#room = room;
    this.#destinationIdentity = destinationIdentity;
    this.#sampleRate = sampleRate;

    this.#roomConnectedFut = new Future();
    this.#room.on(RoomEvent.Connected, this.#handleConnectionStateChanged);
    if (this.#room.isConnected) {
      this.#roomConnectedFut.resolve();
    }
    this.#started = false;
  }

  async start() {
    if (this.#started) return;

    await this.#roomConnectedFut.await;

    console.log('waiting participant........');
    await waitForParticipant(this.#room, this.#destinationIdentity);
    console.log('waiting track.....');
    await waitForTrackPublication(this.#room, this.#destinationIdentity, TrackKind.KIND_VIDEO);
    console.log('started.........');

    this.#started = true;
  }

  async captureFrame(frame: AudioFrame) {
    if (!this.#started) await this.start();

    //  const resampler = new AudioResampler(
    //     22050,
    //     24000,
    //     1,
    //     AudioResamplerQuality.HIGH, // VAD doesn't need high quality
    //   );

    if (!this.#streamWriter) {
      this.#streamWriter = await this.#room.localParticipant.streamBytes({
        name: `AUDIO_${nanoid()}`,
        topic: AUDIO_STREAM_TOPIC,
        destinationIdentities: [this.#destinationIdentity],
        attributes: {
          sample_rate: frame.sampleRate.toString(),
          num_channels: frame.channels.toString(),
        },
      });
      this.#pushedDuration = 0;
    }
    // const resampledFrame = resampler.push(frame);
    // for (const f of resampledFrame) {
    //   await this.#streamWriter.write(Buffer.from(f.data.buffer));
    // }
    const duration = (frame.samplesPerChannel / frame.sampleRate) * 1000; // in ms
    await this.#streamWriter.write(Buffer.from(frame.data.buffer));
    this.#pushedDuration += duration;
    if (this.#pushedDuration >= 500) {
      await sleep(this.#pushedDuration);
      this.#pushedDuration = 0;
    }
  }

  close() {
    if (!this.#streamWriter || !this.#started) return;

    this.#streamWriter.close().then().catch(console.error);
    this.#streamWriter = null;
  }

  async #handleConnectionStateChanged() {
    if (this.#room.isConnected && !this.#roomConnectedFut.done) {
      this.#roomConnectedFut.resolve();
    }
  }
}
