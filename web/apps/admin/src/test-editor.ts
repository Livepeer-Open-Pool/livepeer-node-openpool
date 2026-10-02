import { TaskStatus } from "@lit/task"
import {
  Api,
  type AppTest,
  InvalidInput,
  type JsonCheck,
  type JsonCheckKind,
  type TestBodyKind,
  type TestFile,
  type TestPart,
  type TestPreset,
  testPresets,
} from "@openpool/core"
import { actionStatus, SitePage } from "@openpool/ui"
import { Effect, Encoding, Option } from "effect"
import { css, html, nothing } from "lit"
import { customElement, property, state } from "lit/decorators.js"
import { inRegion, lines, pairs } from "./lib.js"

/** A test as the form holds it while it is being written: text boxes hold text, not lists. */
interface Draft {
  readonly method: string
  readonly path: string
  readonly headers: string
  readonly bodyKind: TestBodyKind
  readonly body: string
  readonly parts: ReadonlyArray<TestPart>
  readonly status: number
  readonly timeout: number
  readonly contentType: string
  readonly minBytes: number
  readonly contains: string
  readonly json: ReadonlyArray<JsonCheck>
  readonly stream: boolean
  readonly minEvents: number
  readonly lastContains: string
}

/** An app with no test: the path is empty, which is what "no test" means. */
export const noTest: AppTest = {
  method: "GET", path: "", headers: {}, body_kind: "none", body: "", parts: [], expect_status: 200, expect_content_type: "",
  expect_contains: [], expect_json: [], expect_min_bytes: 0, expect_stream: Option.none(), timeout_ms: 10000,
}

const draftOf = (test: AppTest): Draft => ({
  method: test.method === "" ? "GET" : test.method,
  path: test.path,
  headers: Object.entries(test.headers).map(([name, value]) => `${name}: ${value}`).join("\n"),
  bodyKind: test.body_kind,
  body: test.body,
  parts: test.parts,
  status: test.expect_status,
  timeout: test.timeout_ms,
  contentType: test.expect_content_type,
  minBytes: test.expect_min_bytes,
  contains: test.expect_contains.join("\n"),
  json: test.expect_json,
  stream: Option.isSome(test.expect_stream),
  minEvents: Option.match(test.expect_stream, { onNone: () => 1, onSome: (s) => s.min_events }),
  lastContains: Option.match(test.expect_stream, { onNone: () => "", onSome: (s) => s.last_contains }),
})

/** The draft as the pool service takes a test. Only what the chosen kind of body uses is sent. */
const wireOf = (draft: Draft): unknown => ({
  method: draft.method,
  path: draft.path.trim(),
  headers: pairs(draft.headers, ":"),
  body_kind: draft.bodyKind,
  body: draft.bodyKind === "json" || draft.bodyKind === "text" ? draft.body : "",
  parts: draft.bodyKind === "form" ? draft.parts : [],
  expect_status: draft.status,
  expect_content_type: draft.contentType.trim(),
  expect_contains: lines(draft.contains),
  expect_json: draft.json.filter((check) => check.path.trim() !== ""),
  expect_min_bytes: draft.minBytes,
  expect_stream: draft.stream ? { min_events: draft.minEvents, last_contains: draft.lastContains } : null,
  timeout_ms: draft.timeout,
})

const size = (bytes: number): string =>
  bytes < 1000 ? `${bytes} bytes` : bytes < 1_000_000 ? `${(bytes / 1000).toFixed(1)} kB` : `${(bytes / 1_000_000).toFixed(1)} MB`

const files = (region: string) => inRegion(region, Api.testFiles)

/** Stores a file in the region, for the upload field at index. */
const upload = (region: string, file: File, limit: number, index: number) =>
  Effect.gen(function* () {
    if (file.size > limit) {
      return yield* new InvalidInput({ message: `${file.name} is ${size(file.size)}. A test file is at most ${Math.floor(limit / 1_048_576)} MB.` })
    }
    const bytes = yield* Effect.tryPromise({
      try: () => file.arrayBuffer(),
      catch: () => new InvalidInput({ message: `${file.name} could not be read.` }),
    })
    const stored = yield* inRegion(
      region,
      Api.uploadTestFile({
        name: file.name,
        content_type: file.type === "" ? "application/octet-stream" : file.type,
        data: Encoding.encodeBase64(new Uint8Array(bytes)),
      }),
    )
    return { stored, index }
  })

const kinds: ReadonlyArray<readonly [TestBodyKind, string]> = [
  ["none", "Nothing"],
  ["json", "JSON"],
  ["text", "Text, sent as it is"],
  ["form", "A form upload, with files"],
]

const checks: ReadonlyArray<readonly [JsonCheckKind, string]> = [
  ["present", "is there"],
  ["not_empty", "is not empty"],
  ["equal", "equals"],
]

/**
 * The test of an app: the request the pool sends a runner, and what a good
 * answer looks like. The page that holds it reads the test with value().
 */
@customElement("app-test-editor")
export class AppTestEditor extends SitePage {
  static override styles = [
    ...SitePage.styles,
    css`
      :host { display: grid; gap: var(--space); }
      textarea.code, input.code, select.code { font-family: var(--font-mono); font-size: var(--step--1); }
      .rows { display: grid; gap: var(--space-s); list-style: none; padding: 0; }
      /* Fields with a hint under them are taller: line the labels up, not the boxes' feet. */
      .fields { align-items: start; }
      .rows > li {
        display: grid; gap: var(--space-xs) var(--space-s); align-items: start;
        grid-template-columns: repeat(auto-fit, minmax(min(11rem, 100%), 1fr));
        padding: var(--space-s); border: 1px solid var(--border); border-radius: var(--radius-s);
      }
      .rows > li > .end { display: flex; justify-content: flex-end; align-self: end; }
      h3 { margin-block-start: var(--space-xs); }
      input[type="file"] { padding: 0.35rem 0.5rem; }
    `,
  ]

  /** The region whose files the test may upload. */
  @property() region = ""
  /** The test the form starts from. A new value starts the form again. */
  @property({ attribute: false }) test: AppTest = noTest

  @state() private draft: Draft = draftOf(noTest)
  @state() private preset = ""

  readonly #files = this.query(files, () => [this.region] as const)
  readonly #upload = this.action(upload, ({ stored, index }) => {
    this.#part(index, { file: stored.id, value: "" })
    void this.#files.run()
  })

  /** The test as filled in, in the form the pool service takes. */
  value(): unknown {
    return wireOf(this.draft)
  }

  protected override willUpdate(changed: Map<PropertyKey, unknown>): void {
    if (changed.has("test")) this.draft = draftOf(this.test)
  }

  #set(change: Partial<Draft>): void {
    this.draft = { ...this.draft, ...change }
  }

  #part(index: number, change: Partial<TestPart>): void {
    this.#set({ parts: this.draft.parts.map((part, i) => (i === index ? { ...part, ...change } : part)) })
  }

  #check(index: number, change: Partial<JsonCheck>): void {
    this.#set({ json: this.draft.json.map((check, i) => (i === index ? { ...check, ...change } : check)) })
  }

  override render() {
    const d = this.draft
    const text = (event: Event): string => (event.target as HTMLInputElement | HTMLTextAreaElement | HTMLSelectElement).value
    const number = (event: Event): number => Number((event.target as HTMLInputElement).value)
    return html`
      <p class="hint">
        The pool sends this request to each runner through the orchestrator, as a customer would. A runner serves customers only
        after it passes. Leave the path empty for no test: such an app's runners wait for you to activate them by hand.
      </p>

      ${this.#presets()}

      <h3>The request</h3>
      <div class="fields">
        <label>
          Method
          <select name="test_method" @change=${(e: Event) => this.#set({ method: text(e) })}>
            ${["GET", "POST", "PUT", "PATCH", "DELETE"].map((method) => html`<option ?selected=${d.method === method}>${method}</option>`)}
          </select>
        </label>
        <label>
          Path
          <input class="code" name="test_path" .value=${d.path} placeholder="/v1/models" @input=${(e: Event) => this.#set({ path: text(e) })} />
        </label>
        <label>
          Time limit in milliseconds
          <input type="number" name="test_timeout" min="100" .value=${String(d.timeout)} @input=${(e: Event) => this.#set({ timeout: number(e) })} />
        </label>
        <label>
          It sends
          <select name="test_body_kind" @change=${(e: Event) => this.#set({ bodyKind: text(e) as TestBodyKind })}>
            ${kinds.map(([kind, label]) => html`<option value=${kind} ?selected=${d.bodyKind === kind}>${label}</option>`)}
          </select>
        </label>
      </div>
      ${d.bodyKind === "json" || d.bodyKind === "text"
        ? html`
            <label>
              Body
              <textarea class="code" name="test_body" .value=${d.body} @input=${(e: Event) => this.#set({ body: text(e) })}></textarea>
              ${d.bodyKind === "json" ? html`<span class="hint">Sent as application/json.</span>` : html`<span class="hint">Sent as it is. Say what it is with a Content-Type header.</span>`}
            </label>
          `
        : nothing}
      ${d.bodyKind === "form" ? this.#parts() : nothing}
      <label>
        Headers <span class="hint">one per line, as Name: value</span>
        <textarea class="code" name="test_headers" .value=${d.headers} @input=${(e: Event) => this.#set({ headers: text(e) })}></textarea>
      </label>

      <h3>A good answer</h3>
      <div class="fields">
        <label>
          Expected status
          <input type="number" name="test_status" min="100" max="599" .value=${String(d.status)} @input=${(e: Event) => this.#set({ status: number(e) })} />
        </label>
        <label>
          Its type starts with
          <input class="code" name="test_content_type" .value=${d.contentType} placeholder="application/json" @input=${(e: Event) => this.#set({ contentType: text(e) })} />
          <span class="hint">Such as audio/ for any sound. Empty asks nothing.</span>
        </label>
        <label>
          It is at least this many bytes
          <input type="number" name="test_min_bytes" min="0" .value=${String(d.minBytes)} @input=${(e: Event) => this.#set({ minBytes: number(e) })} />
          <span class="hint">For sound and pictures. 0 asks nothing.</span>
        </label>
      </div>
      ${this.#jsonChecks()}
      <label>
        The answer must contain <span class="hint">one text per line</span>
        <textarea class="code" name="test_contains" .value=${d.contains} @input=${(e: Event) => this.#set({ contains: text(e) })}></textarea>
      </label>
      <label class="inline">
        <input type="checkbox" name="test_stream" .checked=${d.stream} @change=${(e: Event) => this.#set({ stream: (e.target as HTMLInputElement).checked })} />
        <span>The answer is a stream of events</span>
      </label>
      ${d.stream
        ? html`
            <div class="fields">
              <label>
                It has at least this many events
                <input type="number" name="test_min_events" min="1" .value=${String(d.minEvents)} @input=${(e: Event) => this.#set({ minEvents: number(e) })} />
              </label>
              <label>
                Its last event contains
                <input class="code" name="test_last_contains" .value=${d.lastContains} placeholder="[DONE]" @input=${(e: Event) => this.#set({ lastContains: text(e) })} />
                <span class="hint">Shows the stream ran to its end. Empty asks nothing.</span>
              </label>
            </div>
          `
        : nothing}
    `
  }

  #presets() {
    const chosen = Option.fromNullable(testPresets.find((preset) => preset.id === this.preset))
    return html`
      <div class="fields">
        <label>
          Start from
          <select name="test_preset" .value=${this.preset} @change=${(e: Event) => (this.preset = (e.target as HTMLSelectElement).value)}>
            <option value="">a test of your own</option>
            ${testPresets.map((preset) => html`<option value=${preset.id}>${preset.label}</option>`)}
          </select>
          <span class="hint">Tests for the requests an OpenAI-compatible app takes.</span>
        </label>
      </div>
      ${Option.match(chosen, {
        onNone: () => nothing,
        onSome: (preset) => html`
          <p class="notice">
            ${preset.about} Using it replaces what is filled in below. Put the app's own names where it says MODEL or VOICE.
            <button type="button" class="small" @click=${() => this.#use(preset)}>Use this test</button>
          </p>
        `,
      })}
    `
  }

  #use(preset: TestPreset): void {
    this.draft = draftOf(preset.test)
    this.preset = ""
  }

  #parts() {
    const d = this.draft
    const known = this.#files.value
    const pending = this.#upload.status === TaskStatus.PENDING
    return html`
      <div class="stack-s" role="group" aria-label="Fields of the upload">
        <ol class="rows">
          ${d.parts.map((part, index) => {
            const isFile = part.file !== ""
            const missing = isFile && known !== undefined && !known.files.some((file) => file.id === part.file)
            return html`
              <li>
                <label>
                  Field name
                  <input class="code" .value=${part.name} placeholder="file" @input=${(e: Event) => this.#part(index, { name: (e.target as HTMLInputElement).value })} />
                </label>
                <label>
                  It is
                  <select @change=${(e: Event) => this.#kind(index, (e.target as HTMLSelectElement).value)}>
                    <option value="text" ?selected=${!isFile}>a text</option>
                    <option value="file" ?selected=${isFile}>a file</option>
                  </select>
                </label>
                ${isFile
                  ? html`
                      <label>
                        File
                        <select class="code" @change=${(e: Event) => this.#part(index, { file: (e.target as HTMLSelectElement).value })}>
                          ${missing ? html`<option value=${part.file} selected>a file from the region this was copied from</option>` : nothing}
                          ${(known?.files ?? []).map((file) => html`<option value=${file.id} ?selected=${file.id === part.file}>${this.#fileLabel(file)}</option>`)}
                        </select>
                      </label>
                      <label>
                        Or upload one
                        <input type="file" ?disabled=${pending} @change=${(e: Event) => this.#chosen(e, index)} />
                        <span class="hint">At most ${Math.floor((known?.max_bytes ?? 5_242_880) / 1_048_576)} MB. Kept in this region for the test.</span>
                      </label>
                    `
                  : html`
                      <label>
                        Value
                        <input class="code" .value=${part.value} @input=${(e: Event) => this.#part(index, { value: (e.target as HTMLInputElement).value })} />
                      </label>
                    `}
                <div class="end">
                  <button type="button" class="small quiet" @click=${() => this.#set({ parts: d.parts.filter((_, i) => i !== index) })}>
                    Remove <span class="visually-hidden">field ${part.name === "" ? index + 1 : part.name}</span>
                  </button>
                </div>
              </li>
            `
          })}
        </ol>
        ${actionStatus(this.#upload, "Uploading the file…")}
        <p>
          <button type="button" class="small" @click=${() => this.#set({ parts: [...d.parts, { name: "", value: "", file: "" }] })}>Add a field</button>
        </p>
      </div>
    `
  }

  #fileLabel(file: TestFile): string {
    return file.sample ? `Sample: ${file.name} (${file.about === "" ? size(file.size) : file.about})` : `${file.name} (${size(file.size)})`
  }

  /** A field becomes a file, starting with the first one the region has, or a text again. */
  #kind(index: number, kind: string): void {
    if (kind === "file") {
      this.#part(index, { file: this.#files.value?.files[0]?.id ?? "sample:speech.wav", value: "" })
    } else {
      this.#part(index, { file: "" })
    }
  }

  #chosen(event: Event, index: number): void {
    const input = event.target as HTMLInputElement
    const file = input.files?.[0]
    if (file === undefined) return
    void this.#upload.run([this.region, file, this.#files.value?.max_bytes ?? 5_242_880, index])
    input.value = ""
  }

  #jsonChecks() {
    const d = this.draft
    return html`
      <div class="stack-s" role="group" aria-label="Values in the answer's JSON">
        <p>
          <strong>Values in its JSON</strong>
          <span class="hint">Each is found by a path: names joined by dots, positions in brackets, as in data[0].embedding.</span>
        </p>
        ${d.json.length === 0
          ? nothing
          : html`
              <ol class="rows">
                ${d.json.map(
                  (check, index) => html`
                    <li>
                      <label>
                        Value at
                        <input class="code" .value=${check.path} placeholder="text" @input=${(e: Event) => this.#check(index, { path: (e.target as HTMLInputElement).value })} />
                      </label>
                      <label>
                        It
                        <select @change=${(e: Event) => this.#check(index, { is: (e.target as HTMLSelectElement).value as JsonCheckKind })}>
                          ${checks.map(([kind, label]) => html`<option value=${kind} ?selected=${check.is === kind}>${label}</option>`)}
                        </select>
                      </label>
                      ${check.is === "equal"
                        ? html`
                            <label>
                              What it equals
                              <input class="code" .value=${check.value} @input=${(e: Event) => this.#check(index, { value: (e.target as HTMLInputElement).value })} />
                            </label>
                          `
                        : nothing}
                      <div class="end">
                        <button type="button" class="small quiet" @click=${() => this.#set({ json: d.json.filter((_, i) => i !== index) })}>
                          Remove <span class="visually-hidden">check ${check.path === "" ? index + 1 : check.path}</span>
                        </button>
                      </div>
                    </li>
                  `,
                )}
              </ol>
            `}
        <p>
          <button type="button" class="small" @click=${() => this.#set({ json: [...d.json, { path: "", is: "not_empty", value: "" }] })}>Add a JSON check</button>
        </p>
      </div>
    `
  }
}

declare global {
  interface HTMLElementTagNameMap {
    "app-test-editor": AppTestEditor
  }
}
