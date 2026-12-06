// In-memory stand-in for an SQS FIFO queue, patched onto the real client.
// Models what the code relies on: MessageDeduplicationId dedup, and one
// consumer per message group in flight (a receive can return several messages
// of a group, but no other receive gets that group until they are deleted).
function installFakeSqs(sqsClient) {
  const fake = { queue: [], dedup: new Set(), failSends: 0, nextId: 1 };

  sqsClient.send = async (cmd, opts) => {
    const input = cmd.input;
    switch (cmd.constructor.name) {
      case "SendMessageCommand": {
        if (fake.failSends > 0) {
          fake.failSends--;
          throw new Error("fake SQS unavailable");
        }
        if (fake.dedup.has(input.MessageDeduplicationId)) return {};
        fake.dedup.add(input.MessageDeduplicationId);
        fake.queue.push({ id: String(fake.nextId++), body: input.MessageBody, group: input.MessageGroupId, inflight: false });
        return {};
      }
      case "ReceiveMessageCommand": {
        if (opts?.abortSignal?.aborted) throw Object.assign(new Error("aborted"), { name: "AbortError" });
        await new Promise((r) => setTimeout(r, 2));
        const locked = new Set(fake.queue.filter((m) => m.inflight).map((m) => m.group));
        const out = [];
        for (const m of fake.queue) {
          if (out.length >= 10) break;
          if (m.inflight || locked.has(m.group)) continue;
          m.inflight = true;
          out.push(m);
        }
        return {
          Messages: out.map((m) => ({
            MessageId: m.id,
            Body: m.body,
            ReceiptHandle: m.id,
            Attributes: { MessageGroupId: m.group },
          })),
        };
      }
      case "DeleteMessageBatchCommand": {
        const handles = new Set(input.Entries.map((e) => e.ReceiptHandle));
        fake.queue = fake.queue.filter((m) => !handles.has(m.id));
        return { Failed: [] };
      }
      default:
        throw new Error(`fake SQS: unsupported ${cmd.constructor.name}`);
    }
  };

  /** Drop queued messages for one event (simulates a lost or skipped send). */
  fake.discard = (eventId) => {
    fake.queue = fake.queue.filter((m) => JSON.parse(m.body).eventId !== eventId);
  };

  return fake;
}

module.exports = { installFakeSqs };
