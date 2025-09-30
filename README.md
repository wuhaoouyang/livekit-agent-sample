# Sample Voice Agent

Minimal voice agent using OpenAI STT/Chat and ElevenLabs TTS with optional Beyond Presence avatar.

## Features

- **OpenAI STT**: Transcribes user audio using `gpt-4o-transcribe`
- **OpenAI Chat**: Generates streaming responses using `gpt-4o`
- **ElevenLabs TTS**: Synthesizes speech from text
- **Beyond Presence Avatar**: Optional video avatar support

## Setup

1. Install dependencies:
```bash
npm install
```

2. Set environment variables for API keys

3. Run the agent:
```bash
npm run dev
# or
npm start
```

## Architecture

User Audio → OpenAI STT → OpenAI Chat (streaming) → ElevenLabs TTS → Audio/Video Output

The agent is self-contained with all necessary code copied into the `src` directory.
