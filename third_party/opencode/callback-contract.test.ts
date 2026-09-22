import assert from "node:assert/strict";
import { createServer } from "node:http";
import { test } from "bun:test";
import { HaasPlugin } from "../../.haas/build/plugin.js";
import responses from "../../tests/autogen/fixtures/opencode-callbacks.json";
import type { OverrideInput, OverrideOutput } from "./hooks.ts";

const cases = [
  { name: "read", tool: "read", status: 200, response: responses.read },
  { name: "nonzero shell exit", tool: "bash", status: 200, response: responses.shell },
  { name: "native todo", tool: "todowrite", status: 200, response: responses.passthrough },
  { name: "workspace failure", tool: "read", status: 502, response: responses.failure },
  { name: "obsolete flat result", tool: "read", status: 200, response: responses.read.result },
];

for (const entry of cases) {
  test(`callback contract: ${entry.name}`, async () => {
    const server = createServer(async (request, response) => {
      for await (const _chunk of request) {
        // Consume the request before responding to preserve HTTP connection behavior.
      }
      response.writeHead(entry.status, { "Content-Type": "application/json" });
      response.end(JSON.stringify(entry.response));
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const previous = process.env.HAAS_COORDINATOR_URL;
    try {
      const address = server.address();
      assert.ok(address && typeof address !== "string");
      process.env.HAAS_COORDINATOR_URL = `http://127.0.0.1:${address.port}`;
      const plugin = await HaasPlugin({
        experimental_toolExecutionOverride: true,
        client: {
          session: {
            async get() {
              return { data: { metadata: { haas_session_id: "session" } } };
            },
          },
        },
      } as unknown as Parameters<typeof HaasPlugin>[0]);
      const input: OverrideInput = {
        tool: entry.tool,
        origin: { type: "local" },
        sessionID: "native-session",
        messageID: "message",
        callID: "call",
        args: {},
        abort: new AbortController().signal,
      };
      const output: OverrideOutput = { result: { output: "stale result" } };
      if (entry.status !== 200) {
        await assert.rejects(plugin["tool.execute.override"](input, output), /HTTP 502/);
      } else if (entry.name === "obsolete flat result") {
        await assert.rejects(plugin["tool.execute.override"](input, output), /disposition/);
      } else {
        await plugin["tool.execute.override"](input, output);
        assert.deepEqual(
          output.result,
          "result" in entry.response ? entry.response.result : undefined,
        );
      }
    } finally {
      if (previous === undefined) delete process.env.HAAS_COORDINATOR_URL;
      else process.env.HAAS_COORDINATOR_URL = previous;
      await new Promise<void>((resolve) => {
        server.close(() => resolve());
        server.closeAllConnections();
      });
    }
  });
}
