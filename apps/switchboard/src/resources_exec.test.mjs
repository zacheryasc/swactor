import assert from "node:assert/strict";
import test from "node:test";
import { readExec } from "./resources_exec.mjs";

const contentType = "application/vnd.swactor.machine-exec.v1";
const encoder = new TextEncoder();
const noOutput = () => assert.fail("unexpected output frame");

function frame(tag, data) {
    const bytes = new Uint8Array(5 + data.length);
    new DataView(bytes.buffer).setUint32(0, data.length + 1);
    bytes[4] = tag;
    bytes.set(data, 5);
    return bytes;
}

function terminal(value) {
    return frame(3, encoder.encode(JSON.stringify(value)));
}

function concat(...chunks) {
    const bytes = new Uint8Array(chunks.reduce((size, chunk) => size + chunk.length, 0));
    let offset = 0;
    for (const chunk of chunks) {
        bytes.set(chunk, offset);
        offset += chunk.length;
    }
    return bytes;
}

function response(body, type = contentType) {
    return new Response(body, { headers: { "content-type": type } });
}

function stream(chunks) {
    let at = 0;
    return new ReadableStream({
        pull(controller) {
            if (at === chunks.length) controller.close();
            else controller.enqueue(chunks[at++]);
        },
    });
}

test("opaque frames survive all split positions and one-byte chunks", async () => {
    const stdout = Uint8Array.of(0, 255, 128, 13, 10);
    const stderr = Uint8Array.of(255, 239, 187, 191, 0);
    const empty = new Uint8Array();
    const bytes = concat(frame(1, stdout), frame(2, stderr), frame(1, empty), terminal({ kind: "exited", code: 7 }));
    const splits = [[bytes], Array.from(bytes, (_, i) => bytes.subarray(i, i + 1))];
    for (let cut = 1; cut < bytes.length; cut++) splits.push([bytes.subarray(0, cut), bytes.subarray(cut)]);
    for (const chunks of splits) {
        const output = [];
        const result = await readExec(response(stream(chunks)), (tag, data) => {
            assert.ok(data instanceof Uint8Array);
            output.push([tag, data.slice()]);
        });
        assert.equal(result, "Exit code 7");
        assert.deepEqual(output, [[1, stdout], [2, stderr], [1, empty]]);
    }
});

test("accepts a split maximum-size data frame without merging output", async () => {
    const data = Uint8Array.from({ length: 4096 }, (_, i) => i % 256);
    const bytes = frame(2, data);
    let frames = 0;
    const result = await readExec(response(stream([
        bytes.subarray(0, 5), new Uint8Array(), bytes.subarray(5, 3071),
        concat(bytes.subarray(3071), terminal({ kind: "cancelled" })),
    ])), (tag, output) => {
        assert.equal(tag, 2);
        assert.deepEqual(output, data);
        frames++;
    });
    assert.equal(frames, 1);
    assert.equal(result, "Cancelled");
});

test("preserves distinct typed termination results and exact u64 durations", async () => {
    for (const [value, label] of [
        [{ kind: "exited", code: -2147483648 }, "Exit code -2147483648"],
        [{ kind: "exited", code: 2147483647 }, "Exit code 2147483647"],
        [{ kind: "signaled", number: 9, core_dumped: false }, "Signal 9"],
        [{ kind: "signaled", number: 11, core_dumped: true }, "Signal 11 (core dumped)"],
        [{ kind: "failed" }, "Failed to start"],
        [{ kind: "cancelled" }, "Cancelled"],
        [{ kind: "incomplete_output", limit_ms: "18446744073709551615" }, "Incomplete output (drain limit: 18446744073709551615 ms)"],
        [{ kind: "init_lost" }, "Init lost"],
    ]) {
        assert.equal(await readExec(response(terminal(value)), noOutput), label);
    }
});

test("does not accept truncated frames, missing terminal, or trailing data", async () => {
    const end = terminal({ kind: "exited", code: 0 });
    for (let cut = 1; cut < end.length; cut++) {
        await assert.rejects(readExec(response(end.subarray(0, cut)), noOutput), /truncated frame/);
    }
    const data = frame(1, Uint8Array.of(127));
    await assert.rejects(readExec(response(data.subarray(0, 5)), noOutput), /truncated frame/);
    await assert.rejects(readExec(response(data), () => {}), /missing terminal/);
    for (const chunks of [[concat(end, end)], [end, end], [end, data], [end, Uint8Array.of(0)]]) {
        await assert.rejects(readExec(response(stream(chunks)), noOutput), /data after terminal/);
    }
});

test("validates header bounds, tags, UTF-8 and terminal fields", async () => {
    for (const bytes of [Uint8Array.of(0, 0, 0, 0), frame(1, new Uint8Array(4097))]) {
        await assert.rejects(readExec(response(bytes), noOutput), /frame size/);
    }
    await assert.rejects(readExec(response(frame(4, new Uint8Array())), noOutput), /unknown frame tag/);
    // The bad UTF-8 byte is inside an otherwise valid JSON string; lossy
    // decoding would turn it into a replacement character and accept the JSON.
    const badUtf8 = concat(encoder.encode('{"kind":"'), Uint8Array.of(255), encoder.encode('"}'));
    for (const bytes of [badUtf8, encoder.encode('{"kind":"exited"'), new Uint8Array()]) {
        await assert.rejects(readExec(response(frame(3, bytes)), noOutput), /malformed terminal JSON/);
    }
    for (const value of [
        null, [], { kind: "mystery" }, { kind: "exited" }, { kind: "exited", code: "7" },
        { kind: "exited", code: 0.5 }, { kind: "exited", code: 2147483648 },
        { kind: "signaled", number: 0, core_dumped: false },
        { kind: "signaled", number: 256, core_dumped: false },
        { kind: "signaled", number: 9, core_dumped: "false" },
        { kind: "failed", extra: true }, { kind: "incomplete_output", limit_ms: 1000 },
        { kind: "incomplete_output", limit_ms: "01" },
        { kind: "incomplete_output", limit_ms: "18446744073709551616" },
    ]) {
        await assert.rejects(readExec(response(terminal(value)), noOutput), /unknown or invalid terminal/);
    }
});

test("keeps streamed bytes but rejects lossy or ambiguous terminal fields", async () => {
    const stdout = Uint8Array.of(97, 0);
    const stderr = Uint8Array.of(255);
    for (const [json, label] of [
        ['{"kind":"exited","code":0}', "Exit code 0"],
        [' \n{ "c\\u006fde": 7, "\\u006bind": "exited" }\r\n', "Exit code 7"],
        ['{"kind":"exited","code":1e-400}'],
        ['{"kind":"exited","code":2147483647.00000001}'],
        ['{"kind":"exited","code":7.00000000000000001}'],
        ['{"kind":"exited","code":0.0}'],
        ['{"kind":"exited","code":7,"code":0}'],
        ['{"kind":"exited","code":7,"c\\u006fde":0}'],
        ['{"kind":"failed","\\u006bind":"exited","code":0}'],
        ['{"kind":"signaled","number":9.000000000000000001,"core_dumped":false}'],
        ['{"kind":"signaled","number":9,"core_dumped":true,"core_dumped":false}'],
        ['{"kind":"incomplete_output","limit_ms":"1","limit_ms":"2"}'],
    ]) {
        const bytes = concat(frame(1, stdout), frame(2, stderr), frame(3, encoder.encode(json)));
        const chunks = [];
        for (let at = 0; at < bytes.length; at += 3) chunks.push(bytes.subarray(at, at + 3));
        const output = [];
        const result = readExec(response(stream(chunks)), (tag, data) => output.push([tag, data.slice()]));
        if (label === undefined) await assert.rejects(result, /unknown or invalid terminal/, json);
        else assert.equal(await result, label, json);
        assert.deepEqual(output, [[1, stdout], [2, stderr]], json);
    }
});

test("an abort after a terminal is still incomplete", async () => {
    const cause = new Error("connection dropped");
    let sent = false;
    let outputSeen = false;
    let abortedAfterOutput = false;
    const body = new ReadableStream({
        pull(controller) {
            if (sent) {
                abortedAfterOutput = outputSeen;
                controller.error(cause);
            } else {
                controller.enqueue(concat(frame(1, Uint8Array.of(255)), terminal({ kind: "exited", code: 0 })));
                sent = true;
            }
        },
    }, { highWaterMark: 0 });
    const result = readExec(response(body), (tag, bytes) => {
        assert.equal(tag, 1);
        assert.deepEqual(bytes, Uint8Array.of(255));
        outputSeen = true;
    });
    await assert.rejects(result, (error) => {
        assert.match(error.message, /Incomplete Exec stream: response body failed/);
        assert.equal(error.cause, cause);
        return true;
    });
    assert.equal(abortedAfterOutput, true);
    assert.equal(body.locked, false);
});

test("cancels and unlocks an open body on protocol failure", async () => {
    for (const [type, error] of [[contentType, /unknown frame tag/], ["text/plain", /unexpected content type/]]) {
        let cancelled = false;
        const body = new ReadableStream({
            start(controller) { controller.enqueue(frame(4, new Uint8Array())); },
            cancel() {
                cancelled = true;
                return new Promise(() => {});
            },
        });
        await assert.rejects(readExec(response(body, type), noOutput), error);
        assert.equal(cancelled, true);
        assert.equal(body.locked, false);
    }
    await assert.rejects(readExec(response(null), noOutput), /missing response body/);
});
