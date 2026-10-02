import type { AppTest, JsonCheck, StreamCheck, TestPart } from "./model.js"
import { Option } from "effect"

// Tests for the requests an OpenAI-compatible server takes, to start an
// app's test from. Each is an ordinary test: the operator changes the model
// name, the path or the checks to what the app really serves. MODEL and
// VOICE stand for names only the operator knows.

/** A test to start from. */
export interface TestPreset {
  readonly id: string
  readonly label: string
  /** What the test sends and what it expects, in a sentence. */
  readonly about: string
  readonly test: AppTest
}

/** The files that come with every pool service. */
export const sampleSpeech = "sample:speech.wav"
export const sampleImage = "sample:image.png"

interface Shape {
  readonly method?: "GET" | "POST"
  readonly json?: unknown
  readonly parts?: ReadonlyArray<TestPart>
  readonly type?: string
  readonly minBytes?: number
  readonly checks?: ReadonlyArray<JsonCheck>
  readonly stream?: StreamCheck
  readonly seconds: number
}

const test = (path: string, shape: Shape): AppTest => ({
  method: shape.method ?? "POST",
  path,
  headers: {},
  body_kind: shape.json !== undefined ? "json" : shape.parts !== undefined ? "form" : "none",
  body: shape.json !== undefined ? JSON.stringify(shape.json, null, 2) : "",
  parts: shape.parts ?? [],
  expect_status: 200,
  expect_content_type: shape.type ?? "application/json",
  expect_contains: [],
  expect_json: shape.checks ?? [],
  expect_min_bytes: shape.minBytes ?? 0,
  expect_stream: Option.fromNullable(shape.stream),
  timeout_ms: shape.seconds * 1000,
})

const field = (name: string, value: string): TestPart => ({ name, value, file: "" })
const file = (name: string, id: string): TestPart => ({ name, value: "", file: id })
const present = (path: string): JsonCheck => ({ path, is: "present", value: "" })
const notEmpty = (path: string): JsonCheck => ({ path, is: "not_empty", value: "" })

const hello = [{ role: "user", content: "Say hello." }]

export const testPresets: ReadonlyArray<TestPreset> = [
  {
    id: "models",
    label: "List of models",
    about: "Asks for the models the app serves and expects at least one. It sends nothing, so it fits any OpenAI-compatible app.",
    test: test("/v1/models", { method: "GET", checks: [notEmpty("data")], seconds: 10 }),
  },
  {
    id: "chat",
    label: "Chat completion",
    about: "Sends one short message and expects a reply.",
    test: test("/v1/chat/completions", { json: { model: "MODEL", messages: hello, max_tokens: 16 }, checks: [present("choices[0].message")], seconds: 30 }),
  },
  {
    id: "chat-stream",
    label: "Chat completion, streamed",
    about: "Sends one short message and expects the reply as a stream of events that ends with [DONE].",
    test: test("/v1/chat/completions", {
      json: { model: "MODEL", messages: hello, max_tokens: 16, stream: true },
      type: "text/event-stream",
      stream: { min_events: 2, last_contains: "[DONE]" },
      seconds: 30,
    }),
  },
  {
    id: "responses",
    label: "Response",
    about: "Sends one short input to the Responses API and expects output.",
    test: test("/v1/responses", { json: { model: "MODEL", input: "Say hello.", max_output_tokens: 16 }, checks: [notEmpty("output")], seconds: 30 }),
  },
  {
    id: "completions",
    label: "Text completion",
    about: "Sends a prompt to the older completions API and expects text back.",
    test: test("/v1/completions", { json: { model: "MODEL", prompt: "Hello,", max_tokens: 8 }, checks: [present("choices[0].text")], seconds: 30 }),
  },
  {
    id: "embeddings",
    label: "Embedding",
    about: "Sends a short text and expects a vector.",
    test: test("/v1/embeddings", { json: { model: "MODEL", input: "Open Pool" }, checks: [notEmpty("data[0].embedding")], seconds: 20 }),
  },
  {
    id: "speech",
    label: "Speech from text",
    about: "Sends a sentence and expects sound back: an answer that is audio and not tiny.",
    test: test("/v1/audio/speech", {
      json: { model: "MODEL", input: "Open Pool pays GPU owners for the work their machines do.", voice: "VOICE" },
      type: "audio/",
      minBytes: 1000,
      seconds: 60,
    }),
  },
  {
    id: "transcription",
    label: "Transcription of speech",
    about: "Uploads a spoken sentence and expects its words back.",
    test: test("/v1/audio/transcriptions", { parts: [file("file", sampleSpeech), field("model", "MODEL")], checks: [notEmpty("text")], seconds: 60 }),
  },
  {
    id: "translation",
    label: "Translation of speech",
    about: "Uploads a spoken sentence and expects it back as English text. Upload a clip in another language to test translating.",
    test: test("/v1/audio/translations", { parts: [file("file", sampleSpeech), field("model", "MODEL")], checks: [notEmpty("text")], seconds: 60 }),
  },
  {
    id: "image",
    label: "Image from text",
    about: "Sends a prompt and expects one image.",
    test: test("/v1/images/generations", { json: { model: "MODEL", prompt: "A lighthouse at dusk", n: 1, size: "512x512" }, checks: [present("data[0]")], seconds: 120 }),
  },
  {
    id: "image-edit",
    label: "Image edit",
    about: "Uploads a picture with a prompt and expects one image.",
    test: test("/v1/images/edits", {
      parts: [file("image", sampleImage), field("prompt", "Add a red boat"), field("model", "MODEL")],
      checks: [present("data[0]")],
      seconds: 120,
    }),
  },
]
