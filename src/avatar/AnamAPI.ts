import { AvatarAPI } from './AvatarAPI.js';

interface APIConnectOptions {
  timeout: number;
  max_retry: number;
  retry_interval: number;
}

const DEFAULT_API_CONNECT_OPTIONS: APIConnectOptions = {
  timeout: 30000,
  max_retry: 3,
  retry_interval: 1000,
};

const DEFAULT_API_URL = 'https://api.anam.ai';

/**
 * An asynchronous client for interacting with the Anam API.
 *
 * This class handles authentication, request signing, and retries.
 */
export class AnamAPI implements AvatarAPI {
  private apiKey: string = process.env.ANAM_API_KEY?.trim() || '';
  private connOptions: APIConnectOptions = DEFAULT_API_CONNECT_OPTIONS;
  private personaName: string = 'Cara';
  private avatarId: string = process.env.ANAM_AVATAR_ID;

  constructor() {}

  async createAvatarSession(livekitToken: string): Promise<string> {
    const token = await this.createSessionToken(livekitToken);
    const res = await this.startEngineSession(token);
    return res.sessionId;
  }

  async endAvatarSession(sessionId: string): Promise<void> {
    console.log('Method not implemented.');
  }

  /**
   * Creates a session token to authorize starting an engine session.
   *
   * @returns The created session token (a JWT string).
   */
  async createSessionToken(livekitToken: string): Promise<string> {
    const payload = {
      personaConfig: {
        type: 'ephemeral',
        name: this.personaName,
        avatarId: this.avatarId,
        llmId: 'CUSTOMER_CLIENT_V1',
        maxSessionLengthSeconds: 1800,
      },
      environment: {
        livekitUrl: process.env.LIVEKIT_URL,
        livekitToken: livekitToken,
      },
    };

    const headers = {
      Authorization: `Bearer ${this.apiKey}`, // Use API Key here
      'Content-Type': 'application/json',
    };

    const responseData = await this.post('/v1/auth/session-token', payload, headers);

    const sessionToken = responseData.sessionToken as string | undefined;
    if (!sessionToken) {
      throw new Error('Failed to retrieve sessionToken from API response.');
    }

    return sessionToken;
  }

  /**
   * Starts the engine session using a previously created session token.
   *
   * @param sessionToken - The temporary token from createSessionToken.
   * @returns The session details, including sessionId and engine host info.
   */
  async startEngineSession(sessionToken: string): Promise<Record<string, any>> {
    const headers = {
      Authorization: `Bearer ${sessionToken}`, // Use Session Token here
      'Content-Type': 'application/json',
    };

    return await this.post('/v1/engine/session', {}, headers);
  }

  /**
   * Internal method to make a POST request with retry logic.
   */
  private async post(
    endpoint: string,
    payload: Record<string, any>,
    headers: Record<string, string>,
  ): Promise<Record<string, any>> {
    const url = `${DEFAULT_API_URL}${endpoint}`;

    for (let attempt = 0; attempt < this.connOptions.max_retry; attempt++) {
      try {
        const controller = new AbortController();
        const timeoutId = setTimeout(() => controller.abort(), this.connOptions.timeout);

        const response = await fetch(url, {
          method: 'POST',
          headers: headers,
          body: JSON.stringify(payload),
          signal: controller.signal,
        });

        clearTimeout(timeoutId);

        if (!response.ok) {
          const text = await response.text();
          throw new Error(`Server returned an error for ${url}: ${response.status}\n${text}`);
        }

        return await response.json();
      } catch (error) {
        console.warn(`API request to ${url} failed on attempt ${attempt + 1}`, {
          error: error instanceof Error ? error.message : String(error),
        });

        if (attempt >= this.connOptions.max_retry - 1) {
          throw new Error(`Failed to connect to Anam API at ${url}`);
        }

        await new Promise((resolve) => setTimeout(resolve, this.connOptions.retry_interval));
      }
    }

    throw new Error('Failed to call Anam API after all retries.');
  }
}

export default AnamAPI;
