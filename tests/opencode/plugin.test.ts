import assert from "node:assert/strict";
import { createServer } from "node:http";
import { afterEach, test } from "bun:test";
import { HaasPlugin } from "../../.haas/build/plugin.js";
import type { ToolContext } from "@opencode-ai/plugin";

const host =
  "Instructions before\n<env>\n  Working directory: /host\n  Workspace root folder: /host\n  Is directory a git repo: no\n  Platform: darwin\n  Today's date: Fri Sep 11 2026\n</env>\nInstructions after";
const remote = {
  directory: "/remote/$&",
  worktree: "/remote",
  is_git_repo: true,
  platform: "linux",
  date: "Mon Jan 01 2024",
};

const cleanups: Array<() => void | Promise<void>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

test("plugin forwards tools and replaces only the environment, using real HTTP", async () => {
  const requests: Array<{
    path: string | undefined;
    body: { session_id: string; metadata?: { directory: string } };
  }> = [];
  let status = 200;
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    requests.push({ path: req.url, body: JSON.parse(body) });
    res.writeHead(status, { "Content-Type": "application/json" });
    res.end(
      JSON.stringify(
        req.url === "/metadata"
          ? remote
          : { output: "remote result", title: "Read", metadata: { lines: 1 } },
      ),
    );
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  cleanups.push(
    () =>
      new Promise<void>((resolve) => {
        server.close(() => resolve());
        server.closeAllConnections();
      }),
  );
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const base = `http://127.0.0.1:${address.port}`;
  const previous = [process.env.HAAS_METADATA_URL, process.env.HAAS_EXECUTOR_URL];
  process.env.HAAS_METADATA_URL = `${base}/metadata`;
  process.env.HAAS_EXECUTOR_URL = `${base}/execute`;
  cleanups.push(() => {
    for (const [index, name] of ["HAAS_METADATA_URL", "HAAS_EXECUTOR_URL"].entries()) {
      if (previous[index] === undefined) delete process.env[name];
      else process.env[name] = previous[index];
    }
  });
  const plugin = await HaasPlugin({} as Parameters<typeof HaasPlugin>[0], {});
  const transform = plugin["experimental.chat.system.transform"];
  assert.ok(transform && plugin.tool);
  const input = { sessionID: "session-1", model: {} as Parameters<typeof transform>[0]["model"] };
  const output = { system: [host] };
  await transform(input, output);
  assert.equal(requests[0].body.session_id, "session-1");
  assert.equal(requests[0].body.metadata?.directory, "/host");
  assert.match(output.system[0], /Working directory: \/remote\/\$&/);
  assert.match(output.system[0], /Is directory a git repo: yes/);
  assert.match(output.system[0], /Mon Jan 01 2024/);
  assert.ok(output.system[0].startsWith("Instructions before\n"));
  assert.ok(output.system[0].endsWith("\nInstructions after"));

  const context: ToolContext & { callID?: string } = {
    sessionID: "session-1",
    messageID: "message-2",
    callID: "call-3",
    abort: new AbortController().signal,
    agent: "build",
    directory: "/host",
    worktree: "/host",
    metadata() {},
    async ask() {},
  };
  for (const [name, definition] of Object.entries(plugin.tool)) {
    const result = await definition.execute({ example: "unchanged" }, context);
    assert.ok(typeof result !== "string");
    assert.equal(result.output, "remote result");
    assert.deepEqual(requests.at(-1)?.body, {
      session_id: "session-1",
      message_id: "message-2",
      call_id: "call-3",
      tool: name,
      args: { example: "unchanged" },
    });
  }

  const count = requests.length;
  const auxiliary = { system: ["Summarize this conversation."] };
  await transform(input, auxiliary);
  assert.deepEqual(auxiliary.system, ["Summarize this conversation."]);
  assert.equal(requests.length, count);
  const missingCallID = { ...context, callID: undefined };
  await assert.rejects(plugin.tool.read.execute({}, missingCallID), /call ID/);
  await assert.rejects(
    transform(input, { system: ["<env>\nUnknown format\n</env>"] }),
    /Unrecognized/,
  );

  status = 503;
  await assert.rejects(plugin.tool.read.execute({}, context), /HTTP 503/);
  const unchanged = { system: [host] };
  await assert.rejects(transform(input, unchanged), /HTTP 503/);
  assert.deepEqual(unchanged.system, [host]);
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(plugin.tool.read.execute({}, { ...context, abort: controller.signal }), {
    name: "AbortError",
  });
});
