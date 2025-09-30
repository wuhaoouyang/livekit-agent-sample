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

const DEFAULT_API_URL = 'https://api.bey.dev';

/**
 * An asynchronous client for interacting with the Anam API.
 *
 * This class handles authentication, request signing, and retries.
 */
export class BeyondPresenceAPI implements AvatarAPI {
  private apiKey: string = process.env.BEYOND_API_KEY?.trim() || '';
  private connOptions: APIConnectOptions = DEFAULT_API_CONNECT_OPTIONS;
  private avatarId: string = process.env.BEYOND_AVATAR_ID;

  /**
   * Creates a session token to authorize starting an engine session.
   *
   * @returns The created session token (a JWT string).
   */
  async createSession(livekitToken: string): Promise<string> {
    const payload = {
      avatar_id: this.avatarId,
      livekit_url: process.env.LIVEKIT_URL,
      livekit_token: livekitToken,
    };

    const headers = {
      'x-api-key': `${this.apiKey}`, // Use API Key here
      'Content-Type': 'application/json',
    };

    const responseData = await this.post('/v1/session', payload, headers);

    console.log('BeyondPresenceAPI createSession response:', responseData);
    const session = responseData.id as string | undefined;
    if (!session) {
      throw new Error('Failed to retrieve session from API response.');
    }

    return session;
  }

  createAvatarSession(livekitToken: string): Promise<string> {
    return this.createSession(livekitToken);
  }

  endAvatarSession(sessionId: string): Promise<void> {
    throw new Error('Method not implemented.');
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
          throw new Error(`Failed to connect to API at ${url}`);
        }

        await new Promise((resolve) => setTimeout(resolve, this.connOptions.retry_interval));
      }
    }

    throw new Error('Failed to call API after all retries.');
  }
}

export default BeyondPresenceAPI;
