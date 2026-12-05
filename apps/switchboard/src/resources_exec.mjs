const EXEC_TYPE = "application/vnd.swactor.machine-exec.v1";
const MAX_PAYLOAD = 4096;
const MAX_U64 = "18446744073709551615";

function hasExactTerminalFields(json, fields) {
    // JSON.parse already checked syntax. The wire object contains only scalar
    // fields; scan their original spellings before trusting the decoded values.
    // Integer tokens cannot round to a different in-range i32/u8. Requiring one
    // token per decoded key also rejects duplicates, including escaped aliases.
    const field = /[ \t\r\n]*"(?:[^"\\]|\\.)*"[ \t\r\n]*:[ \t\r\n]*(?:"(?:[^"\\]|\\.)*"|-?(?:0|[1-9][0-9]*)|true|false)[ \t\r\n]*(,|})/y;
    field.lastIndex = json.indexOf("{") + 1;
    for (let i = 0; i < fields; i++) {
        if (field.exec(json)?.[1] !== (i + 1 === fields ? "}" : ",")) return false;
    }
    return fields !== 0;
}

function terminalLabel(bytes) {
    let json;
    let terminal;
    try {
        json = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
        terminal = JSON.parse(json);
    } catch (cause) {
        throw new Error("Invalid Exec stream: malformed terminal JSON", { cause });
    }
    if (terminal !== null && typeof terminal === "object" && !Array.isArray(terminal)) {
        const fields = Object.keys(terminal).length;
        switch (hasExactTerminalFields(json, fields) ? terminal.kind : undefined) {
            case "exited": {
                const { code } = terminal;
                if (fields === 2 && Number.isInteger(code) && code >= -2147483648 && code <= 2147483647) {
                    return `Exit code ${code}`;
                }
                break;
            }
            case "signaled": {
                const { number, core_dumped: coreDumped } = terminal;
                if (fields === 3 && Number.isInteger(number) && number > 0 && number <= 255 && typeof coreDumped === "boolean") {
                    return `Signal ${number}${coreDumped ? " (core dumped)" : ""}`;
                }
                break;
            }
            case "failed":
                if (fields === 1) return "Failed to start";
                break;
            case "cancelled":
                if (fields === 1) return "Cancelled";
                break;
            case "incomplete_output": {
                const limit = terminal.limit_ms;
                if (fields === 2 && typeof limit === "string" && /^(?:0|[1-9][0-9]{0,19})$/.test(limit)
                    && (limit.length < MAX_U64.length || limit <= MAX_U64)) {
                    return `Incomplete output (drain limit: ${limit} ms)`;
                }
                break;
            }
            case "init_lost":
                if (fields === 1) return "Init lost";
                break;
        }
    }
    throw new Error("Invalid Exec stream: unknown or invalid terminal result");
}

// Deliver each opaque output frame synchronously as output(tag, bytes), where
// 1 is stdout and 2 is stderr. The view is only valid during the callback:
// it can alias either the HTTP chunk or a scratch buffer reused across frames.
export async function readExec(response, output) {
    const reader = response.body?.getReader();
    try {
        if (response.headers.get("content-type")?.toLowerCase() !== EXEC_TYPE) {
            throw new Error("Invalid Exec stream: unexpected content type");
        }
        if (!reader) throw new Error("Incomplete Exec stream: missing response body");

        // A frame has a big-endian u32 length (including the tag), u8 tag,
        // and at most 4096 payload bytes; HTTP chunk boundaries are unrelated.
        const header = new Uint8Array(4);
        const length = new DataView(header.buffer);
        let headerUsed = 0;
        let tag = 0;
        let payloadSize = 0;
        let payloadUsed = 0;
        let scratch;
        let terminal;
        for (;;) {
            let chunk;
            try {
                chunk = await reader.read();
            } catch (cause) {
                throw new Error("Incomplete Exec stream: response body failed", { cause });
            }
            if (chunk.done) break;
            const bytes = chunk.value;
            if (!(bytes instanceof Uint8Array)) throw new Error("Invalid Exec stream: expected binary data");
            let offset = 0;
            while (offset < bytes.length) {
                if (terminal !== undefined) throw new Error("Invalid Exec stream: data after terminal result");
                if (headerUsed < header.length) {
                    const count = Math.min(header.length - headerUsed, bytes.length - offset);
                    header.set(bytes.subarray(offset, offset + count), headerUsed);
                    headerUsed += count;
                    offset += count;
                    if (headerUsed < header.length) continue;
                    const size = length.getUint32(0);
                    if (size < 1 || size > MAX_PAYLOAD + 1) throw new Error("Invalid Exec stream: frame size out of bounds");
                    payloadSize = size - 1;
                }
                if (tag === 0) {
                    if (offset === bytes.length) break;
                    tag = bytes[offset++];
                    if (tag < 1 || tag > 3) throw new Error("Invalid Exec stream: unknown frame tag");
                }

                const count = Math.min(payloadSize - payloadUsed, bytes.length - offset);
                if (count === 0 && payloadSize !== 0) break;
                let payload = bytes.subarray(offset, offset + count);
                offset += count;
                if (payloadUsed !== 0 || count < payloadSize) {
                    scratch ??= new Uint8Array(MAX_PAYLOAD);
                    scratch.set(payload, payloadUsed);
                    payloadUsed += count;
                    if (payloadUsed < payloadSize) continue;
                    payload = scratch.subarray(0, payloadSize);
                }
                if (tag === 3) terminal = terminalLabel(payload);
                else output(tag, payload);
                headerUsed = 0;
                tag = 0;
                payloadUsed = 0;
            }
        }
        if (headerUsed !== 0) throw new Error("Incomplete Exec stream: truncated frame");
        if (terminal === undefined) throw new Error("Incomplete Exec stream: missing terminal result");
        return terminal;
    } catch (error) {
        // Signal cancellation without waiting for the underlying source to finish it.
        void reader?.cancel().catch(() => {});
        throw error;
    } finally {
        reader?.releaseLock();
    }
}
