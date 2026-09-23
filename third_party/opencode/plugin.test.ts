import assert from "node:assert/strict";
import { createServer } from "node:http";
import { afterEach, test } from "bun:test";
import { HaasPlugin } from "../../.haas/build/plugin.js";
import type { OverrideInput, OverrideOutput } from "./hooks.ts";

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
    body: Record<string, unknown>;
  }> = [];
  let status = 200;
  let invalidToolResponse: unknown;
  const modelConfig = { model: "test/parent", small_model: "test/small" };
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    const parsed = JSON.parse(body);
    requests.push({ path: req.url, body: parsed });
    res.writeHead(req.url === "/internal/events" ? 204 : status, {
      "Content-Type": "application/json",
    });
    res.end(
      JSON.stringify(
        req.url === "/internal/metadata"
          ? remote
          : (invalidToolResponse ??
              (parsed.tool === "todowrite" && parsed.origin?.type === "local"
                ? { disposition: "passthrough" }
                : {
                    disposition: "handled",
                    result: {
                      output: "remote result",
                      title: "Read",
                      metadata: { lines: 1 },
                    },
                  })),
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
  const previous = process.env.HAAS_COORDINATOR_URL;
  process.env.HAAS_COORDINATOR_URL = base;
  cleanups.push(() => {
    if (previous === undefined) delete process.env.HAAS_COORDINATOR_URL;
    else process.env.HAAS_COORDINATOR_URL = previous;
  });
  const plugin = await HaasPlugin({
    experimental_toolExecutionOverride: true,
    client: {
      app: {
        async agents() {
          return {
            data: [
              {
                name: "explore",
                prompt: "Explore the code",
                model: { providerID: "test", modelID: "parent" },
              },
              { name: "general" },
              { name: "different", model: { providerID: "other", modelID: "parent" } },
              { name: "small", model: { providerID: "test", modelID: "small" } },
            ],
          };
        },
      },
      session: {
        async message() {
          return { data: { info: { role: "assistant", providerID: "test", modelID: "parent" } } };
        },
        async get({ path }: { path: { id: string } }) {
          if (path.id === "child") return { data: { parentID: "session-2" } };
          if (path.id === "missing") return { data: {} };
          return { data: { metadata: { haas_session_id: path.id.replace("session-", "") } } };
        },
      },
    },
  } as unknown as Parameters<typeof HaasPlugin>[0]);
  assert.ok(plugin.config);
  await plugin.config(modelConfig);
  const headers = plugin["chat.headers"];
  assert.ok(headers);
  const outputs = await Promise.all(
    ["session-1", "session-2"].map(async (sessionID) => {
      const output = { headers: { existing: "preserved" } as Record<string, string> };
      await headers({ sessionID, agent: "compaction" } as Parameters<typeof headers>[0], output);
      return output.headers;
    }),
  );
  assert.deepEqual(outputs, [
    { existing: "preserved", "X-HaaS-Agent": "compaction", "X-HaaS-Session-ID": "1" },
    { existing: "preserved", "X-HaaS-Agent": "compaction", "X-HaaS-Session-ID": "2" },
  ]);
  const childOutput = { headers: {} as Record<string, string> };
  await assert.rejects(
    headers({ sessionID: "child" } as Parameters<typeof headers>[0], childOutput),
    /coordinator-assigned identity/,
  );
  await assert.rejects(
    headers({ sessionID: "missing" } as Parameters<typeof headers>[0], childOutput),
    /coordinator-assigned identity/,
  );
  const transform = plugin["experimental.chat.system.transform"];
  assert.ok(transform && plugin.tool);
  const input = { sessionID: "session-1", model: {} as Parameters<typeof transform>[0]["model"] };
  const output = { system: [host] };
  await transform(input, output);
  assert.deepEqual(requests[0].body, { session_id: "1" });
  assert.match(output.system[0], /Working directory: \/remote\/\$&/);
  assert.match(output.system[0], /Is directory a git repo: yes/);
  assert.match(output.system[0], /Mon Jan 01 2024/);
  assert.ok(output.system[0].startsWith("Instructions before\n"));
  assert.ok(output.system[0].endsWith("\nInstructions after"));

  assert.ok(plugin.event);
  const nativeEvent = {
    id: "evt-1",
    type: "session.idle",
    properties: { sessionID: "session-1" },
  };
  await plugin.event({ event: nativeEvent } as Parameters<NonNullable<typeof plugin.event>>[0]);
  assert.deepEqual(requests.at(-1), {
    path: "/internal/events",
    body: { session_id: "1", thread_id: "session-1", event: nativeEvent },
  });
  await Promise.all(
    ["evt-2", "evt-3"].map((id) =>
      plugin.event!({
        event: { ...nativeEvent, id },
      } as Parameters<NonNullable<typeof plugin.event>>[0]),
    ),
  );
  assert.deepEqual(
    requests.slice(-2).map((request) => (request.body.event as { id: string }).id),
    ["evt-2", "evt-3"],
  );

  const context: OverrideInput = {
    tool: "read",
    origin: { type: "local" },
    args: { example: "unchanged" },
    sessionID: "session-1",
    messageID: "message-2",
    callID: "call-3",
    abort: new AbortController().signal,
  };
  const override = plugin["tool.execute.override"];
  assert.deepEqual(plugin.tool, {});
  for (const name of ["read", "question", "custom", "mcp_example"]) {
    const output: OverrideOutput = {};
    const origin: OverrideInput["origin"] =
      name === "mcp_example"
        ? { type: "mcp", server: "server-with.dots", tool: "original/tool.name" }
        : { type: "local" };
    await override({ ...context, tool: name, origin }, output);
    assert.equal(output.result?.output, "remote result");
    assert.deepEqual(output.result?.metadata, { lines: 1 });
    assert.deepEqual(requests.at(-1)?.body, {
      session_id: "1",
      thread_id: context.sessionID,
      message_id: "message-2",
      call_id: "call-3",
      tool: name,
      origin,
      args: { example: "unchanged" },
    });
  }

  const nativeOutput: OverrideOutput = {};
  await override({ ...context, tool: "todowrite" }, nativeOutput);
  assert.equal(nativeOutput.result, undefined);
  assert.deepEqual(requests.at(-1)?.body, {
    session_id: "1",
    thread_id: context.sessionID,
    message_id: "message-2",
    call_id: "call-3",
    tool: "todowrite",
    origin: { type: "local" },
    args: context.args,
  });
  const mcpOutput: OverrideOutput = {};
  await override(
    {
      ...context,
      tool: "todowrite",
      origin: { type: "mcp", server: "example", tool: "todowrite" },
    },
    mcpOutput,
  );
  assert.equal(mcpOutput.result?.output, "remote result");

  const count = requests.length;
  const auxiliary = { system: ["Summarize this conversation."] };
  await transform(input, auxiliary);
  assert.deepEqual(auxiliary.system, ["Summarize this conversation."]);
  assert.equal(requests.length, count);
  const missingCallID = { ...context, callID: "" };
  await assert.rejects(override(missingCallID, {}), /call ID/);
  await assert.rejects(
    transform(input, { system: ["<env>\nUnknown format\n</env>"] }),
    /Unrecognized/,
  );

  for (const [agent, prompt, model] of [
    ["explore", "Explore the code", "test/parent"],
    ["general", null, "test/parent"],
    ["small", null, "test/small"],
  ] as const) {
    const result: OverrideOutput = {};
    await override(
      {
        ...context,
        tool: "task",
        args: {
          prompt: "Find the entry point",
          subagent_type: agent,
          system_prompt: "Untrusted override",
          model: "untrusted/model",
        },
      },
      result,
    );
    assert.equal(result.result?.output, "remote result");
    assert.deepEqual(requests.at(-1)?.body, {
      session_id: "1",
      message_id: context.messageID,
      call_id: context.callID,
      thread_id: context.sessionID,
      tool: "task",
      origin: { type: "local" },
      args: { prompt: "Find the entry point", subagent_type: agent, system_prompt: prompt, model },
      original_args: {
        prompt: "Find the entry point",
        subagent_type: agent,
        system_prompt: "Untrusted override",
        model: "untrusted/model",
      },
    });
  }
  await assert.rejects(
    override({ ...context, tool: "task", args: { subagent_type: "missing" } }, {}),
    /Unknown OpenCode agent/,
  );

  for (const subagent_type of ["different"]) {
    const before = requests.length;
    await assert.rejects(
      override({ ...context, tool: "task", args: { subagent_type } }, {}),
      /not the configured main or small model/,
    );
    assert.equal(requests.length, before);
  }

  modelConfig.small_model = modelConfig.model;
  await plugin.config(modelConfig);
  await override({ ...context, tool: "task", args: { subagent_type: "general" } }, {});
  assert.equal(
    (requests.at(-1)?.body as unknown as { args: { model: string } }).args.model,
    "test/parent",
  );

  // A refreshed config replaces the allowed pair, with no SDK config endpoint.
  let before = requests.length;
  await assert.rejects(
    override({ ...context, tool: "task", args: { subagent_type: "small" } }, {}),
    /not the configured main or small model/,
  );
  assert.equal(requests.length, before);
  await plugin.config({});
  before = requests.length;
  await assert.rejects(
    override({ ...context, tool: "task", args: { subagent_type: "general" } }, {}),
    /not the configured main or small model/,
  );
  assert.equal(requests.length, before);

  invalidToolResponse = {
    disposition: "handled",
    result: { output: "unsupported", attachments: [{ mime: "text/plain" }] },
  };
  await assert.rejects(override(context, {}), /attachments/);
  invalidToolResponse = undefined;

  status = 503;
  await assert.rejects(override({ ...context, tool: "todowrite" }, {}), /HTTP 503/);
  await assert.rejects(override(context, {}), /HTTP 503/);
  const unchanged = { system: [host] };
  await assert.rejects(transform(input, unchanged), /HTTP 503/);
  assert.deepEqual(unchanged.system, [host]);
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(override({ ...context, abort: controller.signal }, {}), {
    name: "AbortError",
  });
});

test("plugin rejects an unpatched runtime", async () => {
  await assert.rejects(HaasPlugin({} as Parameters<typeof HaasPlugin>[0]), /patched OpenCode/);
});
