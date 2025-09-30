import { AvatarAPI } from './AvatarAPI.js';
import FormData from 'form-data';

interface APIConnectOptions {
  timeout: number;
  maxRetry: number;
  retryInterval: number;
}

const DEFAULT_API_CONNECT_OPTIONS: APIConnectOptions = {
  timeout: 30000,
  maxRetry: 3,
  retryInterval: 2000,
};

const DEFAULT_API_URL = 'https://api.hedra.com/public/livekit/v1';
const SAMPLE_RATE = 16000;

/**
 * An asynchronous client for interacting with the Hedra API.
 *
 * This class handles authentication, request signing, and retries.
 */
export class HedraAPI implements AvatarAPI {
  private apiKey: string;
  private connOptions: APIConnectOptions;
  private avatarId?: string;
  private avatarImage?: Buffer | string;

  constructor({
    avatarId,
    avatarImage,
    connOptions = DEFAULT_API_CONNECT_OPTIONS,
  }: {
    avatarId?: string;
    avatarImage?: Buffer | string;
    connOptions?: APIConnectOptions;
  } = {}) {
    this.avatarId = avatarId || process.env.HEDRA_AVATAR_ID;
    this.avatarImage = avatarImage;

    if (!this.avatarId && !this.avatarImage) {
      throw new Error('avatar_id or avatar_image must be provided');
    }

    this.apiKey = process.env.HEDRA_API_KEY?.trim() || '';

    if (!this.apiKey) {
      throw new Error(
        'The api_key must be set either by passing api_key to the client or ' +
          'by setting the HEDRA_API_KEY environment variable',
      );
    }

    this.connOptions = connOptions;
  }

  /**
   * Creates a session token to authorize starting an avatar session.
   *
   * @param livekitToken - The LiveKit JWT token for authentication
   * @returns The created session ID
   */
  async createSession(livekitToken: string): Promise<string> {
    const livekitUrl = process.env.LIVEKIT_URL;

    if (!livekitUrl) {
      throw new Error('LIVEKIT_URL environment variable must be set');
    }

    const formData = new FormData();
    formData.append('livekit_url', livekitUrl);
    formData.append('livekit_token', livekitToken);

    if (this.avatarId) {
      formData.append('avatar_id', this.avatarId);
    }

    if (this.avatarImage) {
      let imageBuffer: Buffer;

      if (typeof this.avatarImage === 'string') {
        // If it's a base64 string or file path, convert to Buffer
        // Assuming base64 for this example
        imageBuffer = Buffer.from(this.avatarImage, 'base64');
      } else if (Buffer.isBuffer(this.avatarImage)) {
        imageBuffer = this.avatarImage;
      } else {
        throw new Error('Unsupported image format');
      }

      formData.append('avatar_image', imageBuffer, {
        filename: 'avatar.jpg',
        contentType: 'image/jpeg',
      });
    }

    const responseData = await this.postFormData('/session', formData);

    console.log('HedraAPI createSession response:', responseData);

    // Hedra API typically returns a session ID in the response
    const sessionId = responseData.session_id || responseData.id;

    if (!sessionId) {
      throw new Error('Failed to retrieve session ID from API response.');
    }

    return sessionId as string;
  }

  /**
   * Creates an avatar session using the provided LiveKit token.
   *
   * @param livekitToken - The LiveKit JWT token for authentication
   * @returns The created session ID
   */
  createAvatarSession(livekitToken: string): Promise<string> {
    return this.createSession(livekitToken);
  }

  /**
   * Ends an avatar session.
   *
   * @param sessionId - The session ID to end
   */
  async endAvatarSession(sessionId: string): Promise<void> {
    // Implement if Hedra API provides an endpoint to end sessions
    // For now, this is a placeholder
    throw new Error('Method not implemented. Hedra API may not support explicit session ending.');
  }

  /**
   * Internal method to make a POST request with FormData and retry logic.
   */
  private async postFormData(endpoint: string, formData: FormData): Promise<Record<string, any>> {
    const url = `${DEFAULT_API_URL}${endpoint}`;

    for (let attempt = 0; attempt < this.connOptions.maxRetry; attempt++) {
      try {
        const controller = new AbortController();
        const timeoutId = setTimeout(() => controller.abort(), this.connOptions.timeout);

        const response = await fetch(url, {
          method: 'POST',
          headers: {
            'x-api-key': this.apiKey,
            ...formData.getHeaders(),
          },
          body: formData as any,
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

        if (attempt >= this.connOptions.maxRetry - 1) {
          throw new Error(`Failed to connect to Hedra API at ${url} after all retries`);
        }

        await new Promise((resolve) => setTimeout(resolve, this.connOptions.retryInterval));
      }
    }

    throw new Error('Failed to call Hedra API after all retries.');
  }
}

export default HedraAPI;
