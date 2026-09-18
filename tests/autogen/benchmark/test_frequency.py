import json

from haas_benchmark.frequency import build_frequency, signature


def test_options_are_exact_but_paths_are_not():
    assert signature(["head", "-n", "20", "a.txt"]) == signature(
        ["head", "-n", "20", "b.txt"]
    )
    assert signature(["head", "-n", "20"]) != signature(["head", "-n20"])
    assert signature(["head", "-n", "20"]) != signature(["head", "-n", "50"])
    assert signature(["ls", "-l", "-a"]) != signature(["ls", "-a", "-l"])


def test_subcommands_inputs_and_end_of_options():
    assert signature(["git", "status", "-sb"]) == ["git", "status", "-sb"]
    assert signature(["rg", "-n", "-e", "needle", "src"]) == [
        "rg",
        "-n",
        "-e",
        "<input>",
        "<arg>",
    ]
    assert signature(["curl", "--output=a", "https://example.org"]) == [
        "curl",
        "--output=<input>",
        "<arg>",
    ]
    assert signature(["cat", "--", "-filename"]) == ["cat", "--", "<arg>"]


def test_frequency_totals_and_html_escaping(tmp_path):
    source = tmp_path / "commands.jsonl"
    source.write_text(
        json.dumps(
            {
                "analysis": {
                    "status": "parsed",
                    "commands": [
                        {"words": ["cat", "one"]},
                        {"words": ["cat", "two"]},
                        {"words": ["<script>", "data"]},
                        {"words": []},
                    ],
                }
            }
        )
    )
    result = build_frequency(source, tmp_path / "output")
    assert result["total_commands"] == 3
    assert result["assignment_only_commands_excluded"] == 1
    assert result["commands"][0]["variants"][0]["count"] == 2
    assert sum(row["count"] for row in result["commands"]) == 3
    report = (tmp_path / "output/frequency.html").read_text()
    assert "<script>" not in report
    assert "&lt;script&gt;" in report
