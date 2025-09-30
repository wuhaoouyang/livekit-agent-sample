import { Room } from '@livekit/rtc-node';
import { AccessToken } from 'livekit-server-sdk';
import WebSocket from 'ws';
import * as fs from 'fs';
import * as path from 'path';
import { nanoid } from 'nanoid';
import { randomUUID } from 'crypto';
import { fileURLToPath } from 'node:url';

import { DataStreamAudioOutput } from './DataStreamAudioOutput.js';
import TavusAPI from './TavusAPI.js';
import AnamAPI from './AnamAPI.js';
import { AvatarAPI } from './AvatarAPI.js';
import BeyondPresenceAPI from './BeyondPresenceAPI.js';
import HedraAPI from './HedraAPI.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const DAILY_API_URL = 'https://gs.daily.co/rooms/check';
const ENABLE_DAILY_LOGGING = false;

export class AvatarSession {
  #apiKey = process.env.TAVUS_API_KEY.trim();
  #identity = `avatar-agent-${nanoid()}`;

  #room: Room | null = null;
  #conversationId: string;

  #ws: WebSocket | null = null;
  #sessionId: string;
  #isWsConnected = false;
  #startTime = 0;
  #wsKeepAliveInterval: NodeJS.Timeout | null = null;

  #avatarApi: AvatarAPI;

  constructor(avatarProvider: string) {
    const provider = avatarProvider;
    if (provider === 'tavus') {
      this.#avatarApi = new TavusAPI();
    } else if (provider === 'anam') {
      this.#avatarApi = new AnamAPI();
    } else if (provider === 'beyond') {
      this.#avatarApi = new BeyondPresenceAPI();
    } else if (provider === 'hedra') {
      this.#avatarApi = new HedraAPI({
        avatarId: process.env.HEDRA_AVATAR_ID,
        // avatarImage: fs.readFileSync(path.join(__dirname, '..', '..', 'assets', 'Rae.jpg')),
      });
    } else {
      throw new Error(`Unsupported avatar provider: ${provider}`);
    }
  }

  private async connectDailyWs(roomId: string) {
    this.#sessionId = randomUUID();
    const res = await fetch(`${DAILY_API_URL}/tavus/${roomId}`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        sessionId: this.#sessionId,
      }),
    });
    const data = await res.json();
    const {
      sigAuthz,
      worker: { wssUri },
    } = data;

    this.#startTime = Date.now();
    try {
      this.#ws = new WebSocket(wssUri, {});
      this.setupEventHandlers();
      await new Promise((resolve, reject) => {
        this.#ws?.on('open', () => {
          this.#isWsConnected = true;
          console.log(`✅ Connected to Daily WebSocket at ${wssUri}`);
          resolve(true);
        });
        setTimeout(() => {
          reject(new Error('WebSocket connection timeout'));
        }, 5000);
      });
    } catch (error) {
      console.error('❌ Connection error:', (error as Error).message);
    }

    this.#ws.send(
      JSON.stringify({
        mtgStr: `tavus/${roomId}`,
        from: this.#sessionId,
        msgStr: 'join-for-sig',
        msgData: {
          sfuRequired: false,
          presence: {
            id: this.#sessionId,
            callState: 'passive',
            rtcType: {},
            name: 'test',
            joinedAt: false,
          },
          sigAuthz,
          mtgSession: { id: randomUUID() },
        },
      }),
    );
    this.startKeepAlive();
  }

  private startKeepAlive() {
    this.#wsKeepAliveInterval = setInterval(() => {
      if (!this.#isWsConnected) return;
      this.#ws.send(
        JSON.stringify({
          msgStr: 'sig-presence',
          msgData: {
            id: this.#sessionId,
            callState: 'passive',
            rtcType: { impl: 'sfu' },
            name: 'test',
            joinedAt: this.#startTime,
          },
        }),
      );
    }, 5000);
  }

  private setupEventHandlers(): void {
    if (!this.#ws) return;

    this.#ws.on('open', () => {
      const connectionTime = Date.now() - (this.#startTime || 0);
      console.log(`✅ Connected successfully in ${connectionTime}ms`);
      this.#isWsConnected = true;
    });

    this.#ws.on('message', (data: WebSocket.RawData, isBinary: boolean) => {
      if (!ENABLE_DAILY_LOGGING) return;

      const timestamp = new Date().toISOString();

      console.log(`\n📨 Message received at ${timestamp}`);
      console.log(`📊 Type: ${isBinary ? 'Binary' : 'Text'}`);
      console.log(`📏 Size: ${data.toString().length} bytes`);

      if (isBinary) {
        const buffer = Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer);
        const hexData = buffer.toString('hex').substring(0, 100);
        console.log(`🔢 Binary data: ${hexData}${buffer.length > 50 ? '...' : ''}`);
      } else {
        const message = data.toString();
        console.log(`📝 Content: ${message}`);

        // Try to parse as JSON for better formatting
        try {
          const parsed = JSON.parse(message);
          console.log('🔍 Parsed JSON:', JSON.stringify(parsed, null, 2));
        } catch (e) {
          // Not JSON, just display as text
        }
      }

      // this.showPrompt();
    });

    this.#ws.on('close', (code: number, reason: Buffer) => {
      console.log(`\n🔌 Connection closed`);
      console.log(`📊 Code: ${code}`);
      console.log(`📝 Reason: ${reason.toString() || 'No reason provided'}`);
      this.#isWsConnected = false;
    });

    this.#ws.on('error', (error: Error) => {
      console.error('❌ WebSocket error:', error.message);
      if ('code' in error) {
        console.error(`📊 Error code: ${(error as any).code}`);
      }
    });
  }

  async start(room: Room) {
    const token = new AccessToken(process.env.LIVEKIT_API_KEY, process.env.LIVEKIT_API_SECRET, {
      identity: this.#identity,
    });
    token.addGrant({ roomJoin: true, room: room.name });
    this.#room = room;
    const livekitToken = await token.toJwt();

    this.#conversationId = await this.#avatarApi.createAvatarSession(livekitToken);
    console.log('Conversation created: ', this.#conversationId);
    // const roomId = res.conversation_url.split('/').pop();
    // this.connectDailyWs(roomId);

    return new DataStreamAudioOutput(room, this.#identity, 22050);
  }

  sendMessage(text: string, inferenceId?: string) {
    // if (!this.#isWsConnected || !this.#ws) return;
    // this.#ws.send(
    //   JSON.stringify({
    //     msgStr: 'sig-msg',
    //     msgData: {
    //       tag: 'x-egassem',
    //       fields: {
    //         message_type: 'conversation',
    //         event_type: 'conversation.echo',
    //         conversation_id: this.#conversationId,
    //         properties: {
    //           inference_id: inferenceId,
    //           modality: 'text',
    //           text,
    //         },
    //       },
    //       envelopeTo: '*',
    //       _sendTs: Date.now(),
    //     },
    //   }),
    // );
  }

  interrupt() {
    // this.#room.localParticipant.publishData(
    //   new TextEncoder().encode(
    //     JSON.stringify({
    //       message_type: 'interrupt',
    //       session_id: this.#sessionId,
    //       timestamp: new Date().toISOString(), // removing Z not needed
    //     }),
    //   ),
    //   {
    //     destination_identities: [],
    //     reliable: true,
    //   },
    // );

    // if (!this.#isWsConnected || !this.#ws) return;
    // this.#ws.send(
    //   JSON.stringify({
    //     msgStr: 'sig-msg',
    //     msgData: {
    //       tag: 'x-egassem',
    //       fields: {
    //         message_type: 'conversation',
    //         event_type: 'conversation.interrupt',
    //         conversation_id: this.#conversationId,
    //       },
    //       envelopeTo: '*',
    //       _sendTs: Date.now(),
    //     },
    //   }),
    // );
  }

  async end() {
    if (this.#conversationId) {
      clearInterval(this.#wsKeepAliveInterval);
      const res = await this.#avatarApi.endAvatarSession(this.#conversationId);
      console.log('Conversation ended', this.#sessionId, this.#room?.metadata);
    }
  }
}
