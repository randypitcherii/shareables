"""Render static, directly labelled bars and equivalent README tables offline."""

import json
from pathlib import Path
from xml.sax.saxutils import escape

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "results"
INK = "#172D3A"
MUTED = "#455D6B"
TEAL = "#006E67"
PURPLE = "#595080"


def chart(name, title, subtitle, rows, footer):
    height = 148 + len(rows) * 48
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 900 {height}" width="900" height="{height}" role="img">',
        f"<title>{escape(title)}</title>",
        '<rect width="100%" height="100%" fill="white"/>',
    ]

    def label(x, y, value, size, color=INK, weight=400):
        parts.append(
            f'<text x="{x}" y="{y}" font-family="Arial, sans-serif" font-size="{size}" font-weight="{weight}" fill="{color}">{escape(value)}</text>'
        )

    label(26, 40, title, 26, weight=700)
    label(26, 69, subtitle, 17, MUTED)
    table = [
        f"![{title}](results/{name}.svg)",
        "",
        "| Comparison | Baseline | Result | Share or reduction |",
        "|---|---:|---:|---:|",
    ]
    for i, (category, base, value, unit) in enumerate(rows):
        y = 98 + i * 48
        share = 100 * value / base
        breakdown = name == "inventory"
        display = f"{share:.0f}%" if breakdown else f"{100 - share:.1f}% less"
        fmt = ",d" if isinstance(value, int) else ".3f"
        before = f"{base:{fmt}} {unit}"
        after = f"{value:{fmt}} {unit}"
        label(26, y + 16, category, 17)
        parts.append(f'<rect x="255" y="{y}" width="370" height="20" fill="#EAF0F2"/>')
        parts.append(
            f'<rect x="255" y="{y}" width="{3.7 * share:.2f}" height="20" fill="{TEAL if breakdown else PURPLE}"/>'
        )
        label(644, y + 16, after, 16)
        label(777, y + 16, display, 16, weight=700)
        table.append(f"| {category} | {before} | {after} | {display} |")
    label(26, height - 20, footer, 15, MUTED)
    (DATA / f"{name}.svg").write_text("\n".join([*parts, "</svg>", ""]))
    return "\n".join(table)


def main():
    data = json.loads((DATA / "matrix_results.json").read_text())
    inv = data["01"]
    counts = inv["counts"]["model"]
    total = sum(counts.values())
    buckets = {
        "Unchanged": "unchanged",
        "Automatic rewrite": "rewrite",
        "Host function": "host",
        "Lost aggregate limit": "lost_limit",
        "Dynamic infinity check": "infinity",
    }
    if set(buckets.values()) != set(counts):
        raise ValueError("Review the new inventory buckets")
    flagged = total - counts["unchanged"] - counts["rewrite"]
    first = chart(
        "inventory",
        f"Extra checks flagged {flagged:,} of {total:,} models",
        "Each track represents the full synthetic project. The last three groups needed custom fixes.",
        [(k, total, counts[v], "models") for k, v in buckets.items()],
        f"Row 01  /  SQLGlot {inv['sqlglot']}  ·  {inv['strict_warnings_or_errors']} native warnings or errors  ·  Tests excluded from model counts",
    )
    runs = data["02"]["runs"]
    tokens = data["05"]
    second = chart(
        "savings",
        f"The final retry skipped {data['02']['skipped_successes']} of {len(runs[3]['success'])} dbt nodes",
        "Each track is its own baseline (100%). The purple bar shows the time or tokens still used.",
        [
            (
                f"{inv['workers']} workers vs serial",
                inv["serial_seconds"],
                inv["parallel_seconds"],
                "s",
            ),
            ("Retry vs full rebuild", runs[3]["seconds"], runs[2]["seconds"], "s"),
            (
                "Filtered vs all calls",
                tokens["all_tokens"],
                tokens["gated_tokens"],
                "tokens",
            ),
        ],
        "Rows 01, 02, 05  /  Local inventory  ·  Live eight-view build  ·  Replay of 12 assessment calls",
    )
    path = ROOT / "README.md"
    text = path.read_text()
    left, right = "<!-- charts:start -->", "<!-- charts:end -->"
    before, rest = text.split(left)
    _, after = rest.split(right)
    path.write_text("\n\n".join([before + left, first, second, right + after]))


if __name__ == "__main__":
    main()
