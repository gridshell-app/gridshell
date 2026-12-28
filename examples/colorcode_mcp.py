"""colorCode - an example of a custom GridShell tool: color coding for financial models.

A small MCP server with one tool, registered next to gridshell-mcp. It is an
example to copy and change, not part of the gridshell package. It needs
`pip install gridshell`, and takes the same flags as gridshell-mcp:

  claude mcp add gridshell-colorcode -- python /path/to/colorcode_mcp.py --port 3010

Classification:
  input        a typed number or date, or a formula with no letters (=1+2)
  cross-sheet  any other formula that contains "!"
  formula      any other formula
Text, checkboxes and empty cells are left alone. Borders of formula cells are
cleared only where the cell had the input colors before, so lines under totals
survive.

Known limit: values that spill from a formula (ARRAYFORMULA, FILTER and the
like) report no formula of their own, so spilled numbers are colored as inputs.
"""

import asyncio
import copy
import json
import re

import mcp.types as types
from mcp.server.lowlevel import Server
from mcp.server.stdio import stdio_server

from gridshell import mcp_grid

# borderStyle is "None" or a key of BORDER_STYLES.
BORDER_STYLES = {"Solid": "SOLID", "Dotted": "DOTTED", "Dashed": "DASHED"}
DEFAULTS = {
    "inputs": {
        "fontColor": "#0000ff",
        "fillColor": "#ffff99",
        "noFill": False,
        "borderColor": "#cccccc",
        "borderStyle": "Dotted",
    },
    "formulas": {
        "fontColor": "#000000",
        "fillColor": "#ffffff",
        "noFill": True,
        "borderColor": "#000000",
        "borderStyle": "None",
    },
    "crossSheetLinks": {
        "fontColor": "#008000",
        "fillColor": "#ffffff",
        "noFill": True,
        "borderColor": "#000000",
        "borderStyle": "None",
    },
}
MAX_CELLS = 100_000

_LETTER = re.compile(r"[a-zA-Z]")
# How the add-on returns a date cell.
_DATE = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z")

TOOL = types.Tool(
    name="colorCode",
    description=(
        "Color-code numbers and formulas in a range of the Google Sheets spreadsheet: typed "
        "numbers = inputs (blue font, yellow fill, light gray dotted border); formulas black, "
        "no fill; formulas with a cross-sheet reference green. Text and empty cells are "
        "untouched; borders of formula cells are cleared only where the cell used to be an "
        "input. Run it over label "
        ".. last series column after EVERY write. `overrides` (optional): "
        "{inputs|formulas|crossSheetLinks: {fontColor, fillColor, noFill, borderColor, "
        "borderStyle: None|Solid|Dotted|Dashed}}, colors as #rrggbb."
    ),
    input_schema={
        "type": "object",
        "properties": {
            "sheet": {"type": "string", "description": "Sheet name."},
            "range": {"type": "string", "description": 'A1 range, e.g. "B5:P40".'},
            "overrides": {"type": "object"},
        },
        "required": ["sheet", "range"],
    },
)


def classify(formula, value):
    number = isinstance(value, (int, float)) and not isinstance(value, bool)
    number = number or (isinstance(value, str) and bool(_DATE.fullmatch(value)))
    if not formula:  # getFormulas() returns "" for anything typed
        return "inputs" if number else None
    if number and not _LETTER.search(formula):
        return "inputs"
    return "crossSheetLinks" if "!" in formula else "formulas"


def column_letters(col):
    letters = ""
    while col:
        col, rem = divmod(col - 1, 26)
        letters = chr(65 + rem) + letters
    return letters


def to_ranges(cells):
    """Sorted (row, col) pairs -> A1 ranges, neighbors in a row merged."""
    spans = []
    for row, col in cells:
        if spans and spans[-1][0] == row and spans[-1][2] == col - 1:
            spans[-1][2] = col
        else:
            spans.append([row, col, col])
    return [f"{column_letters(a)}{r}:{column_letters(b)}{r}" for r, a, b in spans]


async def run_batch(connection, chains):
    """One runBatch call; returns each chain's value or raises."""
    batch = await connection.call("runBatch", {"ops": [{"chain": c} for c in chains]})
    if batch.get("status") != "complete":
        error = batch.get("error") or {}
        raise RuntimeError(error.get("message") or batch.get("message") or str(batch))
    return [result.get("value") for result in batch["results"]]


def step(method, *args):
    return {"method": method, "args": list(args)}


def style_ops(sheet_chain, ranges, style):
    target = sheet_chain + [step("getRangeList", ranges)]
    fill = None if style["noFill"] else style["fillColor"]  # None resets the fill
    return [
        target + [step("setFontColor", style["fontColor"])],
        target + [step("setBackground", fill)],
    ]


def border_op(sheet_chain, ranges, style):
    draw = style["borderStyle"] != "None"
    color = style["borderColor"] if draw else None
    line = None
    if draw:
        line = {"__enum": f"SpreadsheetApp.BorderStyle.{BORDER_STYLES[style['borderStyle']]}"}
    # top, left, bottom, right, inside vertical, inside horizontal (None = keep)
    border = step("setBorder", draw, draw, draw, draw, draw, None, color, line)
    return sheet_chain + [step("getRangeList", ranges), border]


async def color_code(connection, args):
    settings = copy.deepcopy(DEFAULTS)
    for kind, override in (args.get("overrides") or {}).items():
        if kind not in settings or not isinstance(override, dict):
            raise ValueError(f"overrides keys must be {', '.join(DEFAULTS)}")
        if "fillColor" in override:
            settings[kind]["noFill"] = False
        settings[kind].update(override)

    sheet_chain = [step("getActive"), step("getSheetByName", args["sheet"])]
    target = sheet_chain + [step("getRange", args["range"])]
    # Size check first, so an oversized range is never read.
    try:
        first_row, first_col, rows, cols = await run_batch(
            connection,
            [target + [step(m)] for m in ("getRow", "getColumn", "getNumRows", "getNumColumns")],
        )
    except RuntimeError as exc:
        where = f"range {args['range']!r} on sheet {args['sheet']!r}"
        raise ValueError(f"cannot open {where}; check both names ({exc})") from exc
    if rows * cols > MAX_CELLS:
        raise ValueError(f"range has {int(rows * cols)} cells, over {MAX_CELLS}; split it")

    formulas, values, fills, fonts = await run_batch(
        connection,
        [
            target + [step(m)]
            for m in ("getFormulas", "getValues", "getBackgrounds", "getFontColors")
        ],
    )

    inputs = settings["inputs"]
    input_colors = (inputs["fillColor"].lower(), inputs["fontColor"].lower())
    cells = {kind: [] for kind in DEFAULTS}
    former_inputs = {"formulas": [], "crossSheetLinks": []}
    for i, row in enumerate(formulas):
        for j, formula in enumerate(row):
            kind = classify(formula, values[i][j])
            if kind is None:
                continue
            position = (int(first_row) + i, int(first_col) + j)
            cells[kind].append(position)
            if kind != "inputs" and (fills[i][j].lower(), fonts[i][j].lower()) == input_colors:
                former_inputs[kind].append(position)

    ops, clears, draws = [], [], []
    for kind, positions in cells.items():
        if not positions:
            continue
        ops += style_ops(sheet_chain, to_ranges(positions), settings[kind])
        bordered = positions if kind == "inputs" else former_inputs[kind]
        if bordered:
            (draws if kind == "inputs" else clears).append(
                border_op(sheet_chain, to_ranges(bordered), settings[kind])
            )
    # Neighbors share an edge: clear first, so it can't erase an input's box.
    ops += clears + draws
    if ops:
        await run_batch(connection, ops)

    return {
        "sheet": args["sheet"],
        "range": args["range"],
        **{kind: len(positions) for kind, positions in cells.items()},
    }


async def main():
    url, connect_auth = mcp_grid.build_runtime_config()
    connection = mcp_grid.HostConnection(url, connect_auth)

    async def on_list_tools(ctx, params):
        return types.ListToolsResult(tools=[TOOL])

    async def on_call_tool(ctx, params):
        try:
            if params.name != TOOL.name:
                raise ValueError(f"unknown tool {params.name!r}")
            text = json.dumps(await color_code(connection, params.arguments or {}))
            failed = False
        except KeyError as exc:
            text, failed = f"Error: missing argument {exc}", True
        except Exception as exc:  # report it to the agent, keep the server up
            text, failed = f"Error: {exc}", True
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=text)], is_error=failed
        )

    server = Server("gridshell-colorcode", on_list_tools=on_list_tools, on_call_tool=on_call_tool)
    async with stdio_server() as (read_stream, write_stream):
        await server.run(read_stream, write_stream, server.create_initialization_options())


if __name__ == "__main__":
    asyncio.run(main())
