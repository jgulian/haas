import { tool } from "@opencode-ai/plugin";

const s = tool.schema;
export const environmentSchema = s.object({
  directory: s.string().min(1),
  worktree: s.string().min(1),
  is_git_repo: s.boolean(),
  platform: s.string().min(1),
  date: s.string().min(1),
});

export type Environment = ReturnType<typeof environmentSchema.parse>;
type EnvironmentBlock = { index: number; text: string; values: Environment };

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
    return { index, text: match[0], values: environmentSchema.parse(values) };
  }
}

// The paragraphs of OpenCode's shell description that it renders from this host: its OS, its
// `$SHELL` and its temporary directory. The shell's commands run in the workspace, whose platform
// the environment block names, so none of them may reach the model.
const hostParagraphs = [
  /^Be aware: OS: [^\n]*, Shell: [^\n]*\n\n/m,
  /^Use `[^`\n]*` for temporary work outside the workspace\.[^\n]*\n\n/m,
];

/** The shell description without the paragraphs that describe this host. */
export function withoutHostDetails(description: string): string {
  return hostParagraphs.reduce((text, paragraph) => {
    if (!paragraph.test(text))
      throw new Error(`Unrecognized OpenCode shell description: missing ${paragraph}`);
    return text.replace(paragraph, "");
  }, description);
}

export function replaceEnvironment(
  system: string[],
  block: EnvironmentBlock,
  environment: Environment,
) {
  const values = environmentSchema.parse(environment);
  const lines = Object.entries(fields).map(([key, label]) => {
    const raw = values[key as keyof Environment];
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
