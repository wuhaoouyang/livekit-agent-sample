import { AccessToken } from 'livekit-server-sdk';
import { AvatarAPI } from './AvatarAPI.js';

const DEFAULT_API_URL = 'https://tavusapi.com/v2';

class TavusAPI implements AvatarAPI {
  #apiKey = process.env.TAVUS_API_KEY.trim();
  #replicaId: string = process.env.TAVUS_REPLICA_ID || '';
  #personaId?: string = process.env.TAVUS_PERSONA_ID;

  constructor() {}

  async createConversation(livekitToken: string) {
    const data = await fetch(`${DEFAULT_API_URL}/conversations`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-api-key': this.#apiKey,
      },
      body: JSON.stringify({
        replica_id: this.#replicaId,
        persona_id: this.#personaId,
        conversation_name: 'avatar',
        properties: {
          participant_left_timeout: 10,
          participant_absent_timeout: 30,
          livekit_ws_url: process.env.LIVEKIT_URL,
          livekit_room_token: livekitToken,
        },
      }),
    });
    return await data.json();
  }

  async endConversation(conversationId: string) {
    const data = await fetch(`${DEFAULT_API_URL}/conversations/${conversationId}/end`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-api-key': this.#apiKey,
      },
    });

    return await data.text();
  }

  async createAvatarSession(livekitToken: string): Promise<string> {
    const res = await this.createConversation(livekitToken);
    return res.conversation_id;
  }

  async endAvatarSession(sessionId: string): Promise<void> {
    return this.endAvatarSession(sessionId);
  }
}

export default TavusAPI;
