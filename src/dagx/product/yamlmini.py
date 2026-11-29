"""A small YAML subset parser (zero runtime dependencies, the project rule:
test tooling only as dependencies, so the pipeline format is parsed here
instead of pulling in a YAML library).

Supported subset (enough for pipeline files, documented honestly):

- comments: "#" to end of line (a "#" inside a quoted string is kept)
- blank lines are ignored
- mappings by indentation: `key: value` or `key:` with a nested block
- block lists: `- item` (scalar) or `- key: value` (a mapping item whose
  other keys are indented past the dash)
- flow lists: `[a, b, c]`, flow mappings: `{a: 1, b: 2}`
- scalars: integers, floats, true/false, null/~/empty, single or double
  quoted strings, bare strings

Precondition (caller): the text is in this subset.
Postcondition (callee): returns the parsed structure (dict/list/scalars);
raises YamlError naming the offending line otherwise.
Checked by: callee.
"""

from __future__ import annotations

from typing import Any, List, Tuple


class YamlError(ValueError):
    """The text is outside the supported subset. Carries a line hint."""


def loads(text: str) -> Any:
    """Parse YAML-subset text. Checked by: callee (YamlError)."""
    lines = _prepare(text)
    if not lines:
        return None
    value, next_index = _parse_block(lines, 0, lines[0][0])
    if next_index != len(lines):
        raise YamlError(f"unparsed content near line {next_index + 1}")
    return value


def load_file(path: str) -> Any:
    """Parse a YAML-subset file (utf-8)."""
    with open(path, "r", encoding="utf-8") as handle:
        return loads(handle.read())


# ---------------------------------------------------------------------------


def _prepare(text: str) -> List[Tuple[int, str]]:
    out: List[Tuple[int, str]] = []
    for number, raw in enumerate(text.splitlines(), start=1):
        line = _strip_comment(raw).rstrip()
        if not line.strip():
            continue
        if "\t" in line[: len(line) - len(line.lstrip())]:
            raise YamlError(f"tabs are not supported (line {number})")
        indent = len(line) - len(line.lstrip(" "))
        out.append((indent, line.strip()))
    return out


def _strip_comment(line: str) -> str:
    quote = None
    for index, char in enumerate(line):
        if char in ("'", '"'):
            quote = None if quote == char else (char if quote is None else quote)
        elif char == "#" and quote is None and (index == 0 or line[index - 1] in " \t"):
            return line[:index]
    return line


def _parse_block(lines, index, indent):
    if lines[index][1].startswith("- "):
        return _parse_list(lines, index, indent)
    return _parse_map(lines, index, indent)


def _parse_map(lines, index, indent):
    result: dict = {}
    while index < len(lines):
        level, content = lines[index]
        if level < indent:
            break
        if level > indent:
            raise YamlError(f"unexpected indent near line {index + 1}")
        if content.startswith("- "):
            break
        key, sep, rest = content.partition(":")
        if not sep:
            raise YamlError(f"expected 'key: value' near line {index + 1}")
        key = key.strip()
        rest = rest.strip()
        if rest:
            result[key] = _scalar(rest)
            index += 1
        elif index + 1 < len(lines) and lines[index + 1][0] > level:
            value, index = _parse_block(lines, index + 1, lines[index + 1][0])
            result[key] = value
        else:
            result[key] = None
            index += 1
    return result, index


def _parse_list(lines, index, indent):
    result: list = []
    while index < len(lines):
        level, content = lines[index]
        if level != indent or not content.startswith("- "):
            break
        item = content[2:].strip()
        if _looks_like_map_item(item):
            sub = [(level + 2, item)]
            index += 1
            while index < len(lines) and lines[index][0] > level:
                sub.append(lines[index])
                index += 1
            value, _ = _parse_map(sub, 0, level + 2)
            result.append(value)
        elif item:
            result.append(_scalar(item))
            index += 1
        else:
            index += 1
            if index < len(lines) and lines[index][0] > level:
                value, index = _parse_block(lines, index, lines[index][0])
                result.append(value)
            else:
                result.append(None)
    return result, index


def _looks_like_map_item(item: str) -> bool:
    if not item or item[0] in "[\"'":
        return False
    key, sep, _rest = item.partition(":")
    return bool(sep) and " " not in key.strip() and "." not in key.strip()


def _scalar(text: str) -> Any:
    if text.startswith("[") and text.endswith("]"):
        inner = text[1:-1].strip()
        if not inner:
            return []
        return [_scalar(part.strip()) for part in inner.split(",")]
    if text.startswith("{") and text.endswith("}"):
        inner = text[1:-1].strip()
        if not inner:
            return {}
        result: dict = {}
        for part in inner.split(","):
            key, sep, value = part.partition(":")
            if not sep:
                raise YamlError(f"bad flow mapping: {text}")
            result[key.strip()] = _scalar(value.strip())
        return result
    if len(text) >= 2 and text[0] == text[-1] and text[0] in ("'", '"'):
        return text[1:-1]
    lowered = text.lower()
    if lowered in ("true", "false"):
        return lowered == "true"
    if lowered in ("null", "~", ""):
        return None
    try:
        return int(text)
    except ValueError:
        pass
    try:
        return float(text)
    except ValueError:
        pass
    return text
