import { tool } from "@opencode-ai/plugin";

const s = tool.schema;
export const metadataSchema = s.object({
  directory: s.string().min(1),
  worktree: s.string().min(1),
  is_git_repo: s.boolean(),
  platform: s.string().min(1),
  date: s.string().min(1),
});
export const resultSchema = s
  .object({
    output: s.string(),
    title: s.string().optional(),
    metadata: s.record(s.string(), s.unknown()).optional(),
  })
  .strict();
export const executionResultSchema = s.discriminatedUnion("disposition", [
  s
    .object({
      disposition: s.literal("handled"),
      result: resultSchema,
    })
    .strict(),
  s.object({ disposition: s.literal("passthrough") }).strict(),
]);

export type Metadata = ReturnType<typeof metadataSchema.parse>;
type EnvironmentBlock = { index: number; text: string };

const fields = {
  directory: "Working directory",
  worktree: "Workspace root folder",
  is_git_repo: "Is directory a git repo",
  platform: "Platform",
  date: "Today's date",
};

export function environmentBlock(system: string[]): EnvironmentBlock | undefined {
  for (let index = 0; index < system.length; index++) {
    const match = /^<env>\r?\n([\s\S]*?)^<\/env>/m.exec(system[index]);
    if (!match) continue;
    const values: Record<string, string | boolean> = {};
    for (const [key, label] of Object.entries(fields)) {
      const line = match[1]
        .split(/\r?\n/)
        .find((line) => line.trimStart().startsWith(`${label}: `));
      if (!line) throw new Error(`Unrecognized OpenCode environment block: missing ${label}`);
      values[key] = line.trimStart().slice(label.length + 2);
    }
    if (values.is_git_repo !== "yes" && values.is_git_repo !== "no")
      throw new Error("Invalid OpenCode Git metadata");
    values.is_git_repo = values.is_git_repo === "yes";
    metadataSchema.parse(values);
    return { index, text: match[0] };
  }
}

export function replaceEnvironment(system: string[], block: EnvironmentBlock, metadata: Metadata) {
  const values = metadataSchema.parse(metadata);
  const lines = Object.entries(fields).map(([key, label]) => {
    const raw = values[key as keyof Metadata];
    const value = typeof raw === "boolean" ? (raw ? "yes" : "no") : raw;
    if (/[\r\n]/.test(value)) throw new Error(`Metadata ${key} must be a single line`);
    return `  ${label}: ${value}`;
  });
  // A function replacement preserves literal dollar signs in paths.
  system[block.index] = system[block.index].replace(
    block.text,
    () => `<env>\n${lines.join("\n")}\n</env>`,
  );
}

export async function post(url: string, body: unknown, signal?: AbortSignal): Promise<unknown> {
  const response = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    signal,
  });
  if (!response.ok)
    throw new Error(
      `Haas service returned HTTP ${response.status}: ${(await response.text()).slice(0, 1000)}`,
    );
  return response.status === 204 ? undefined : response.json();
}
