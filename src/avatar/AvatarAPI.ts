export interface AvatarAPI {
  createAvatarSession(livekitToken: string): Promise<string>;
  endAvatarSession(sessionId: string): Promise<void>;
}
