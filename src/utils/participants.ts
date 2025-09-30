import { RemoteParticipant } from '@livekit/rtc-node';

export function isAgentParticipant(participant: RemoteParticipant): boolean {
  return participant.name.includes('agent') || participant.identity.includes('avatar');
}
