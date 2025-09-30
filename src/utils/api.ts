import { TrackPublication, Participant } from '@livekit/rtc-node';
import { nanoid } from 'nanoid';
import { ParticipantMeta } from '../interface.js';
import { getHost } from '../config.js';
import { Brand, Env } from '../constants.js';

function trimLastPeriod(sentence: string) {
  if (sentence.endsWith('.')) {
    return sentence.slice(0, -1);
  }
  return sentence;
}

const getIntrivoApiKey = (env: Env) => {
  const envKeyMap: Record<string, string> = {
    [Env.Dev]: process.env.INTRIVO_API_KEY_DEV || '',
    [Env.Qa]: process.env.INTRIVO_API_KEY_QA || '',
    [Env.Canary]: process.env.INTRIVO_API_KEY_CANARY || '',
    [Env.Prod]: process.env.INTRIVO_API_KEY_PROD || '',
  };
  return envKeyMap[env] || process.env.INTRIVO_API_KEY_DEV || '';
};

export async function postResult({
  brand,
  env,
  chatRoomId,
  trackPublication,
  participant,
  text,
}: {
  brand: Brand;
  env: Env;
  chatRoomId: string;
  trackPublication: TrackPublication;
  participant: Participant;
  text: string;
}) {
  const track = trackPublication.track;
  console.log(`[${participant.name}][${trackPublication.source}][${chatRoomId}]:`, text);
  if (process.env.IS_DEBUG) return;
  const participantMeta = JSON.parse(participant.metadata) as ParticipantMeta;
  const sender = participantMeta
    ? {
        type: 'user',
        id: participantMeta.userId,
        name: participant.name,
      }
    : {
        type: 'guest',
        name: participant.name,
      };
  const message = {
    type: 'message',
    timestamp: new Date().toISOString(),
    client_message_id: nanoid(),
    sender,
    contents: [
      {
        subtype: 'audio_transcript',
        payload: {
          text: trimLastPeriod(text),
        },
      },
    ],
  };
  const data = { data: [message] };
  const API_HOST = getHost(brand, env);
  const INTRIVO_API_KEY = getIntrivoApiKey(env);
  const POST_URL = `${API_HOST}/webhook/livekit_agent/chat_rooms/{{chat_room_id}}/chat_messages`;
  const response = await fetch(POST_URL.replace('{{chat_room_id}}', chatRoomId), {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      'x-api-key': `${INTRIVO_API_KEY}`,
    },
    body: JSON.stringify(data),
  });
  if (response.status >= 200 && response.status < 300) {
    console.log('Post message to backend success');
  } else {
    console.log(POST_URL.replace('{{chat_room_id}}', chatRoomId));
    console.log(JSON.stringify(data));
    console.log(`Response code: ${response.status}, body: ${await response.text()}`);
  }
}
