import { describe, expect, it } from "@effect/vitest"
import { Arbitrary, DateTime, Option, Redacted, Schema } from "effect"
import * as M from "../src/index.js"
import { some } from "./kit.js"

// Round trips: what is decoded encodes back to what decodes to the same value.
const roundTrips = <A, I>(name: string, schema: Schema.Schema<A, I>) =>
  it.prop(`${name} survives the wire and back`, [Arbitrary.make(schema)], ([value]) => {
    const again = Schema.decodeSync(schema)(Schema.encodeSync(schema)(value))
    return JSON.stringify(Schema.encodeSync(schema)(again)) === JSON.stringify(Schema.encodeSync(schema)(value))
  })

describe("wire schemas", () => {
  roundTrips("Session", M.Session)
  roundTrips("Price", M.Price)
  roundTrips("ApplicationDraft", M.ApplicationDraft)
  roundTrips("Settings", M.Settings)
  roundTrips("AppInput", M.AppInput)
  roundTrips("AppTest", M.AppTest)
  roundTrips("Earning", M.Earning)
  roundTrips("LeaderboardEntry", M.LeaderboardEntry)
  roundTrips("SiteConfig", M.SiteConfig)
})

describe("the pool service's JSON", () => {
  it("reads a machine the way the service writes one", () => {
    const machine = Schema.decodeUnknownSync(M.Machine)({
      id: "mch_abc",
      member_id: "mem_abc",
      label: "box-1",
      gpus: [{ gpu_id: "gpu_4090", count: 2 }],
      status: "approved",
      created_at: "2026-10-01T12:00:00Z",
      last_seen_at: "2026-10-01T12:05:00.123456789Z",
      assignments: [
        {
          id: "asg_1", machine_id: "mch_abc", app_id: "app_1", app_name: "vllm/qwen2.5-7b-instruct", capacity: 2,
          status: "active", version: "1.0.0", upgrading: true, created_at: "2026-10-01T12:00:00Z", updated_at: "2026-10-01T12:00:00Z",
        },
      ],
      reported: {
        agent_version: "0.1.0", generation: "abc", containers: [{ service: "app-asg_1", state: "running", health: "healthy" }],
        gpus: [{ name: "NVIDIA GeForce RTX 4090", memory_mb: 24564 }], reported_at: "2026-10-01T12:05:00Z",
      },
    })
    expect(machine.assignments[0]?.upgrading).toBe(true)
    expect(Option.isNone(machine.credential_created_at)).toBe(true)
    expect(DateTime.formatIso(some(machine.last_seen_at))).toBe("2026-10-01T12:05:00.123Z")
    const report = some(machine.reported)
    expect(Option.isNone(report.error)).toBe(true)
    expect(report.gpus[0]?.memory_mb).toBe(24564)
  })

  it("reads the lists Go writes as null as empty", () => {
    const machine = Schema.decodeUnknownSync(M.Machine)({
      id: "mch_abc", member_id: "mem_abc", label: "box-1", gpus: null, status: "pending",
      created_at: "2026-10-01T12:00:00Z", assignments: null,
    })
    expect(machine.gpus).toEqual([])
    expect(machine.assignments).toEqual([])
    expect(Schema.decodeUnknownSync(M.Applications)({ applications: null }).applications).toEqual([])
  })

  it("reads who the caller is, member or not", () => {
    const stranger = Schema.decodeUnknownSync(M.Me)({
      region: { id: "us-east", name: "US East" }, address: "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed", member: null, applications: [],
    })
    expect(Option.isNone(stranger.member)).toBe(true)
  })

  it("keeps a credential's secret out of anything printed", () => {
    const credential = Schema.decodeUnknownSync(M.NewCredential)({
      machine_id: "mch_abc", secret: "opc_secret", agent_command: "docker run -e OPENPOOL_CREDENTIAL=opc_secret agent", commands: [],
    })
    expect(JSON.stringify(credential)).not.toContain("opc_secret")
    expect(String(credential.secret)).not.toContain("opc_secret")
    expect(Redacted.value(credential.secret)).toBe("opc_secret")
    expect(Redacted.value(some(credential.agent_command))).toContain("OPENPOOL_CREDENTIAL=opc_secret")
  })

  it("reads amounts of wei larger than a JSON number", () => {
    const batch = Schema.decodeUnknownSync(M.Batch)({
      id: "bat_1", first_round: 4100, last_round: 4106, status: "ready", pot_wei: "123456789012345678901234567890",
      commission_bps: 1500, payable_wei: "104938270660493827066049382706", total_fees_wei: "5", other_fees_wei: "0",
      created_at: "2026-10-01T12:00:00Z",
    })
    expect(batch.pot_wei).toBe(123456789012345678901234567890n)
    expect(batch.items).toEqual([])
  })

  it("reads how far a region has read the chain for its pot, and that it is stuck", () => {
    // Beside an orchestrator that reports its own redemptions there is no such reading.
    const fork = Schema.decodeUnknownSync(M.WalletStatus)({ configured: false, owed_wei: "0", awaiting_approval_wei: "0" })
    expect(Option.isNone(fork.pot)).toBe(true)

    const reading = Schema.decodeUnknownSync(M.WalletStatus)({
      configured: true, address: "0x52908400098527886E0F7030069857D2E4169EE7", chain_id: 42161, balance_wei: "5", owed_wei: "0", awaiting_approval_wei: "0",
      pot: { read_through_block: 527786807, round: 4419, read_at: "2026-11-26T17:00:00Z" },
    })
    const pot = some(reading.pot)
    expect(pot.read_through_block).toBe(527786807)
    expect(pot.round).toBe(4419)
    expect(Option.isNone(pot.error)).toBe(true)

    const stuck = Schema.decodeUnknownSync(M.WalletStatus)({
      configured: true, owed_wei: "0", awaiting_approval_wei: "0",
      pot: { read_through_block: 527786807, round: 4419, read_at: "2026-11-26T17:00:00Z", error: "finalized block: 503", error_since: "2026-11-26T18:30:00Z" },
    })
    expect(some(some(stuck.pot).error)).toBe("finalized block: 503")
    expect(Option.isSome(some(stuck.pot).error_since)).toBe(true)
  })

  it("refuses what it does not understand instead of guessing", () => {
    expect(Schema.decodeUnknownEither(M.Member)({ id: "mem_1", address: "not an address" })._tag).toBe("Left")
    expect(Schema.decodeUnknownEither(M.Runner)({ runner_id: "r", state: "sleeping" })._tag).toBe("Left")
  })
})

describe("an app's test", () => {
  const read = Schema.decodeUnknownSync(M.AppTest)

  it("reads a test written before uploads existed", () => {
    const test = read({ method: "GET", path: "/v1/models", expect_status: 200, expect_contains: ["data"], timeout_ms: 5000 })
    expect(test.body_kind).toBe("none")
    expect(test.parts).toEqual([])
    expect(test.expect_json).toEqual([])
    expect(test.expect_min_bytes).toBe(0)
    expect(Option.isNone(test.expect_stream)).toBe(true)
  })

  it("reads an upload and its checks the way the service writes them, and writes them back the same", () => {
    const wire = {
      method: "POST", path: "/v1/audio/translations", body_kind: "form",
      parts: [{ name: "file", file: "sample:speech.wav" }, { name: "model", value: "whisper-1" }],
      expect_status: 200, expect_content_type: "application/json",
      expect_json: [{ path: "text", is: "not_empty" }, { path: "language", is: "equal", value: "english" }],
      expect_stream: { min_events: 2, last_contains: "[DONE]" }, timeout_ms: 60000,
    }
    const test = read(wire)
    expect(test.parts).toEqual([{ name: "file", value: "", file: "sample:speech.wav" }, { name: "model", value: "whisper-1", file: "" }])
    expect(test.expect_stream).toEqual(Option.some({ min_events: 2, last_contains: "[DONE]" }))
    expect(Schema.encodeSync(M.AppTest)(test)).toMatchObject({ ...wire, parts: [{ name: "file", file: "sample:speech.wav" }, { name: "model", value: "whisper-1" }] })
    expect(() => read({ ...wire, body_kind: "xml" })).toThrow()
    expect(() => read({ ...wire, expect_json: [{ path: "text", is: "matches" }] })).toThrow()
  })

  it("reads a file with and without what is in it", () => {
    const files = Schema.decodeUnknownSync(M.TestFiles)({
      max_bytes: 5242880,
      files: [
        { id: "sample:speech.wav", name: "speech.wav", content_type: "audio/wav", size: 119918, sample: true, about: "A spoken sentence" },
        { id: `sha256:${"ab".repeat(32)}`, name: "hola.mp3", content_type: "audio/mpeg", size: 27, sample: false, created_at: "2026-10-02T12:00:00Z" },
      ],
    })
    expect(files.files.map((file) => file.sample)).toEqual([true, false])
    expect(files.files[1]?.about).toBe("")
    const whole = Schema.decodeUnknownSync(M.TestFileContent)({ id: "sample:image.png", name: "image.png", content_type: "image/png", size: 4, sample: true, data: "iVBORw==" })
    expect(whole.data).toBe("iVBORw==")
  })
})

describe("the tests to start from", () => {
  it("are each a whole test the service takes, under a name of their own", () => {
    expect(new Set(M.testPresets.map((preset) => preset.id)).size).toBe(M.testPresets.length)
    for (const preset of M.testPresets) {
      const wire = Schema.encodeSync(M.AppTest)(preset.test)
      expect(Schema.decodeUnknownSync(M.AppTest)(wire), preset.id).toEqual(preset.test)
      expect(preset.test.path.startsWith("/v1/"), preset.id).toBe(true)
      expect(preset.test.timeout_ms, preset.id).toBeGreaterThan(0)
      if (preset.test.body_kind === "json") expect(() => JSON.parse(preset.test.body) as unknown, preset.id).not.toThrow()
    }
  })

  it("cover what is sent as JSON, what is uploaded, what comes back as sound and what comes back as a stream", () => {
    const by = (id: string) => M.testPresets.find((preset) => preset.id === id)?.test
    expect(by("models")).toMatchObject({ method: "GET", body_kind: "none" })
    expect(by("translation")?.parts).toEqual([{ name: "file", value: "", file: M.sampleSpeech }, { name: "model", value: "MODEL", file: "" }])
    expect(by("image-edit")?.parts[0]).toEqual({ name: "image", value: "", file: M.sampleImage })
    expect(by("speech")).toMatchObject({ expect_content_type: "audio/", expect_min_bytes: 1000, expect_json: [] })
    expect(by("chat-stream")?.expect_stream).toEqual(Option.some({ min_events: 2, last_contains: "[DONE]" }))
    expect(by("embeddings")?.expect_json).toEqual([{ path: "data[0].embedding", is: "not_empty", value: "" }])
  })
})
