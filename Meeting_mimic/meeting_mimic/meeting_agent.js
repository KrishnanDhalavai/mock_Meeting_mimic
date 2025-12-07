/**
 * meeting_agent.js
 *
 * - Reads mock_meeting.json (workload + conversation)
 * - Simulates streaming transcript (delays from conversation.delay_ms)
 * - Maintains a short rolling history of previous turns
 * - When wake word is detected, captures:
 *     - recent history (N previous turns)
 *     - the speech after the wake word until a stop punctuation OR maxChars
 * - Builds a prompt containing:
 *     - situation (meeting meta)
 *     - conversation history (recent)
 *     - captured user request (post-wake text)
 *     - formatting instructions
 * - Calls a Hugging Face model (via Inference API) with retries and logging
 * - Sends the response to a TTS WebSocket server as JSON {type:'speak', text:...}
 *
 * Requirements:
 *   npm install axios ws dotenv
 * Env:
 *   HUGGINGFACE_API_TOKEN (or set in .env)
 */

const fs = require('fs');
const path = require('path');
const axios = require('axios');
const WebSocket = require('ws');
require('dotenv').config();

// ---------- CONFIG ----------
const MOCK_PATH = path.join(__dirname, 'mock_meeting.json'); // the JSON you replace with the sample I gave
const TTS_WS_URL = 'ws://localhost:4000';                     // mock TTS server address
const HF_MODEL = 'mistralai/Mistral-7B-Instruct';            // change to another HF model if needed
const HF_API_URL = `https://api-inference.huggingface.co/models/${HF_MODEL}`;
const HUGGINGFACE_TOKEN = process.env.HUGGINGFACE_API_TOKEN || process.env.HF_TOKEN || null;

// How many previous turns to include in the "history" sent to the LLM
const HISTORY_TURNS = 6;

// Command capture control
const WAKE_WORD = 'agent';          // wake word to start capture (case-insensitive)
const STOP_PUNCT = ['.', '?', '!']; // stop on these punctuation characters
const MAX_CHARS = 600;             // hard cap for captured user text

// LLM call tuning
const LLM_MAX_TOKENS = 256;
const LLM_TEMP = 0.2;
const LLM_RETRIES = 2;

// ---------- Small utilities ----------
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const safeLower = (s) => (s || '').toLowerCase().trim();

// ---------- Load & validate mock meeting JSON ----------
function loadMock(filePath) {
  if (!fs.existsSync(filePath)) {
    throw new Error(`mock file not found at ${filePath}`);
  }
  const raw = fs.readFileSync(filePath, 'utf8');
  try {
    const data = JSON.parse(raw);
    return data;
  } catch (err) {
    console.error('Failed to parse mock JSON:', err.message);
    throw err;
  }
}

// ---------- Simulated transcript stream (async generator) ----------
// yields { speaker_id, speaker_name, text }
async function* transcriptStreamFromConversation(conversation) {
  for (const turn of conversation) {
    const delay = Number.isFinite(turn.delay_ms) ? turn.delay_ms : 0;
    if (delay > 0) await sleep(delay);
    yield {
      speaker_id: turn.speaker_id,
      speaker_name: turn.speaker_name,
      text: turn.text || '',
    };
  }
}

// ---------- LLM call with retries and logging ----------
async function callHfModel(prompt) {
  if (!HUGGINGFACE_TOKEN) {
    throw new Error("HUGGINGFACE_API_TOKEN not set.");
  }

  const url = "https://router.huggingface.co";

  // IMPORTANT: HF's router expects this structure
  const body = {
    inputs: prompt,
    parameters: {
      max_new_tokens: LLM_MAX_TOKENS,
      temperature: LLM_TEMP
    },
    model: HF_MODEL   // <--- REQUIRED NOW
  };

  const headers = {
    Authorization: `Bearer ${HUGGINGFACE_TOKEN}`,
    "Content-Type": "application/json"
  };

  try {
    const res = await axios.post(url, body, { headers, timeout: 60000 });
    const data = res.data;

    console.log("[HF Router] Status:", res.status);
    console.log("[HF Router] Preview:", JSON.stringify(data).slice(0, 200));

    // ROUTER RETURNS DIFFERENT SHAPES. COMMON CASES:
    if (Array.isArray(data) && data[0]?.generated_text) {
      return data[0].generated_text;
    }

    if (data.generated_text) {
      return data.generated_text;
    }

    if (data.error) {
      throw new Error(data.error);
    }

    // fallback for unknown shape
    return typeof data === "string" ? data : JSON.stringify(data);

  } catch (err) {
    console.error("[HF Router] Error:", err.response?.data || err.message);
    throw err;
  }
}

// ---------- TTS WebSocket client ----------
// Sends JSON messages like { type: 'speak', text: '...' }
class TtsWsClient {
  constructor(url) {
    this.url = url;
    this.ws = null;
    this.ready = false;
  }

  connect(timeoutMs = 5000) {
    return new Promise((resolve, reject) => {
      const ws = new WebSocket(this.url);

      ws.on('open', () => {
        this.ws = ws;
        this.ready = true;
        console.log('[TTS WS] connected to', this.url);
        resolve();
      });

      ws.on('message', (m) => {
        // print server-side events like audio_ready
        console.log('[TTS WS] server->', m.toString().slice(0, 500));
      });

      ws.on('error', (err) => {
        console.error('[TTS WS] error', err.message || err);
      });

      ws.on('close', () => {
        this.ready = false;
        console.log('[TTS WS] closed');
      });

      // simple connection timeout
      setTimeout(() => {
        if (!this.ready) reject(new Error('TTS WS connect timeout'));
      }, timeoutMs);
    });
  }

  speak(text) {
    if (!this.ready || !this.ws) throw new Error('TTS WS not connected');
    const payload = { type: 'speak', text, meta: { ts: Date.now() } };
    this.ws.send(JSON.stringify(payload));
    console.log('[TTS WS] sent speak payload (len):', text.length);
  }

  close() {
    if (this.ws) this.ws.close();
    this.ready = false;
  }
}

// ---------- Build prompt: situation + recent history + captured request ----------
function buildPrompt({ workload, recentTurns, capturedText }) {
  // Meeting meta
  const meta = [
    `Meeting title: ${workload.title}`,
    `Date: ${workload.date}`,
    `Duration (minutes): ${workload.duration_minutes}`,
    'Participants:',
    ...(workload.participants || []).map(
      (p) => ` - ${p.name} (${p.role})${p.is_host ? ' [HOST]' : ''}`
    ),
  ].join('\n');

  // recent conversation history (we include both speaker name and text)
  const historyText = (recentTurns || [])
    .map((t) => `${t.speaker_name}: ${t.text}`)
    .join('\n');

  const userSection = `Captured user request (after wake word):\n"${capturedText.trim()}"`;

  const formatInstructions = [
    'Instructions:',
    '- Respond concisely in 1-3 sentences.',
    '- If user asks for a summary, provide a short bullet or one-sentence summary.',
    '- If user asks for tasks/assignees, respond with a short structured list.',
  ].join('\n');

  const prompt = [
    '--- Situation ---',
    meta,
    '',
    '--- Recent conversation (before wake word) ---',
    historyText,
    '',
    '--- Captured request ---',
    userSection,
    '',
    '--- Output format instructions ---',
    formatInstructions,
  ].join('\n');

  return prompt;
}

// ---------- Main flow: read mock, simulate stream, keep history, detect wake, capture after and send ----------

async function runAgent() {
  console.log('Loading mock meeting from', MOCK_PATH);
  const mock = loadMock(MOCK_PATH);

  const workload = mock.workload || mock.meeting || {};
  const conversation = mock.conversation || mock.transcript || [];

  // Connect to TTS WS
  const tts = new TtsWsClient(TTS_WS_URL);
  await tts.connect();

  // Prepare rolling history buffer (array of recent turns)
  const recentTurns = []; // will keep up to HISTORY_TURNS items (oldest first)

  // Create the transcript async iterator
  const transcript = transcriptStreamFromConversation(conversation);

  // We need to handle capturing after wake word: stateful variables
  // But here detection is done in the capture loop below
  for await (const turn of transcript) {
    // Always push the incoming turn into recent history buffer
    recentTurns.push({ speaker_id: turn.speaker_id, speaker_name: turn.speaker_name, text: turn.text || '' });
    if (recentTurns.length > HISTORY_TURNS) recentTurns.shift(); // keep limited length

    console.log(`[STREAM] ${turn.speaker_name}: ${turn.text}`);

    // Check for wake word in this turn (case-insensitive)
    const lower = safeLower(turn.text);
    if (!lower.includes(WAKE_WORD)) {
      // No wake word found—continue reading
      continue;
    }

    // WAKE WORD FOUND - start capturing
    console.log('[DETECT] Wake word found. Preparing to capture full request.');

    // Build context: deep-copy the recent turns before the wake-word turn (we want conversation BEFORE wake)
    const indexOfWakeInRecent = recentTurns.length - 1; // last pushed turn is the current turn containing wake word
    const historyBeforeWake = recentTurns.slice(Math.max(0, indexOfWakeInRecent - HISTORY_TURNS), indexOfWakeInRecent);

    // Extract text after the wake word in the current turn
    const currentLower = safeLower(turn.text);
    const wakeIndex = currentLower.indexOf(WAKE_WORD);
    let captured = turn.text.slice(wakeIndex + WAKE_WORD.length).trim(); // after wake

    // Now we need to continue reading subsequent turns (if any) until stop punctuation or max chars
    // We'll read from the transcript iterator (which is the same async generator)
    // Note: we already consumed the current turn; next loop iteration yields next turn
    let finished = false;
    while (!finished) {
      // If captured already ends with stop punctuation or is long, we stop
      const lastChar = captured.slice(-1);
      if ((lastChar && STOP_PUNCT.includes(lastChar)) || captured.length >= MAX_CHARS) {
        finished = true;
        break;
      }

      // Peek the next incoming chunk: read next from transcript (await)
      const { value: nextTurn, done } = await transcript.next();
      if (done) {
        // no more transcript pieces
        finished = true;
        break;
      }

      // We got the next turn object
      // push it to recentTurns too (maintain history)
      recentTurns.push({ speaker_id: nextTurn.speaker_id, speaker_name: nextTurn.speaker_name, text: nextTurn.text || '' });
      if (recentTurns.length > HISTORY_TURNS) recentTurns.shift();

      console.log(`[STREAM - post-wake] ${nextTurn.speaker_name}: ${nextTurn.text}`);

      // Append the new speech to captured (add a space)
      captured = (captured + ' ' + (nextTurn.text || '')).trim();

      // Loop will re-check stop punctuation / maxChars
    }

    // At this point 'historyBeforeWake' contains the prior N turns, and 'captured' contains the full request
    console.log('[CAPTURE] history turns:', historyBeforeWake.map(t => `${t.speaker_name}: ${t.text}`).join(' | '));
    console.log('[CAPTURE] captured text:', captured);

    // Build the prompt for the LLM with the situation + history + captured request
    const prompt = buildPrompt({ workload, recentTurns: historyBeforeWake, capturedText: captured });

    // Log and persist the prompt for debugging
    console.log('[PROMPT] Sending to LLM (preview):', prompt.slice(0, 800));
    try {
      const reply = await callHfModel(prompt);
      console.log('[LLM Reply]\n', reply.slice(0, 1000));

      // Save to log file
      fs.appendFileSync(path.join(__dirname, 'agent_output.log'),
        `\n=== ${new Date().toISOString()} ===\nPrompt:\n${prompt}\nReply:\n${reply}\n`);

      // Send to TTS WebSocket
      try {
        tts.speak(reply);
        console.log('[TTS WS] Sent reply to TTS');
      } catch (ttsErr) {
        console.error('[TTS ERROR] failed to send to TTS WS:', ttsErr.message || ttsErr);
      }
    } catch (llmErr) {
      console.error('[LLM ERROR] call failed:', llmErr.message || llmErr);
      // Fallback reply so TTS gets something meaningful
      const fallback = "I couldn't reach the language model right now. Please try again in a moment.";
      fs.appendFileSync(path.join(__dirname, 'agent_output.log'),
        `\n=== ${new Date().toISOString()} ===\nPrompt:\n${prompt}\nReply: FALLBACK\n`);
      try {
        tts.speak(fallback);
      } catch (e) {
        console.error('[TTS ERROR] sending fallback to TTS failed', e.message || e);
      }
    }
  } // end for await (transcript)

  // Stream ended
  console.log('Transcript stream ended. Closing TTS WS.');
  tts.close();
}

// Run the agent
runAgent().catch((err) => {
  console.error('Fatal agent error:', err.message || err);
  process.exit(1);
});
