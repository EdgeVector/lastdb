"""Load formula_text from the immutable LastDB commit that published a stable release."""

import ast
import base64
import re

from nightly_plan import REPOSITORY
from stable_tap import api

SOURCE = re.compile(r"[0-9a-f]{40}\Z")
PUBLISH = "scripts/release/stable_publish.py"
MAX_PUBLISH_BYTES = 256 * 1024
_CACHE = {}
_BUILTINS = {
    "False": False, "True": True, "None": None, "dict": dict, "len": len,
    "list": list, "str": str, "tuple": tuple,
}


def qualified_formula_text(source):
    """Return formula_text bound to the publisher at this exact 40-character source SHA."""
    if not isinstance(source, str) or SOURCE.fullmatch(source) is None:
        raise ValueError("The stable plan source is not a full commit SHA")
    cached = _CACHE.get(source)
    if cached is None:
        cached = _formula_text_from(_publisher_at(source), source)
        _CACHE[source] = cached
    return cached


def _publisher_at(source):
    row = api(f"repos/{REPOSITORY}/contents/{PUBLISH}?ref={source}")
    if (not isinstance(row, dict) or row.get("type") != "file" or row.get("encoding") != "base64"
            or not isinstance(row.get("content"), str) or type(row.get("size")) is not int
            or not 0 < row["size"] <= MAX_PUBLISH_BYTES):
        raise ValueError("The release source formula publisher is unavailable")
    try:
        raw = base64.b64decode(row["content"], validate=False)
        text = raw.decode("utf-8")
    except (ValueError, UnicodeDecodeError) as error:
        raise ValueError("The release source formula publisher is unreadable") from error
    if len(raw) != row["size"] or not text:
        raise ValueError("The release source formula publisher is unreadable")
    return text


def _formula_text_from(text, source):
    try:
        tree = ast.parse(text, filename=PUBLISH + "@" + source)
        namespace = {"__builtins__": _BUILTINS}
        exec(compile(_formula_module(tree), PUBLISH + "@" + source, "exec"), namespace)
        formula_text = namespace["formula_text"]
    except (SyntaxError, ValueError, KeyError, TypeError, NameError) as error:
        raise ValueError("The release source formula publisher cannot produce formula_text") from error
    if not callable(formula_text):
        raise ValueError("The release source formula publisher cannot produce formula_text")
    return formula_text


def _formula_module(tree):
    assigns, functions, order = {}, {}, []
    for node in tree.body:
        target = _assign_target(node)
        if target is not None:
            assigns[target] = node
            order.append(node)
        elif isinstance(node, ast.FunctionDef):
            functions[node.name] = node
            order.append(node)
    if "formula_text" not in functions or functions["formula_text"].decorator_list:
        raise ValueError("The release source formula publisher has no formula_text")
    needed_assigns, needed_functions = _needed(functions["formula_text"], assigns, functions)
    body = [node for node in order
            if (_assign_target(node) in needed_assigns)
            or (isinstance(node, ast.FunctionDef) and node.name in needed_functions)]
    module = ast.Module(body=body, type_ignores=[])
    return ast.fix_missing_locations(module)


def _assign_target(node):
    if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
        return node.targets[0].id
    if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
        return node.target.id
    return None


def _needed(formula_text, assigns, functions):
    needed_assigns, needed_functions = set(), {"formula_text"}
    pending = [formula_text]
    while pending:
        node = pending.pop()
        bound = _bound_names(node)
        for child in ast.walk(node):
            if isinstance(child, (ast.Import, ast.ImportFrom)):
                raise ValueError("The release source formula publisher cannot produce formula_text")
            if not isinstance(child, ast.Name) or not isinstance(child.ctx, ast.Load) or child.id in bound:
                continue
            if child.id in functions and child.id not in needed_functions:
                helper = functions[child.id]
                if helper.decorator_list:
                    raise ValueError("The release source formula publisher cannot produce formula_text")
                needed_functions.add(child.id)
                pending.append(helper)
            elif child.id in assigns and child.id not in needed_assigns:
                needed_assigns.add(child.id)
                pending.append(assigns[child.id])
    return needed_assigns, needed_functions


def _bound_names(node):
    names = set()
    if isinstance(node, ast.FunctionDef):
        names.update(arg.arg for arg in node.args.args)
        names.update(arg.arg for arg in node.args.kwonlyargs)
        if node.args.vararg is not None:
            names.add(node.args.vararg.arg)
        if node.args.kwarg is not None:
            names.add(node.args.kwarg.arg)
    for child in ast.walk(node):
        if isinstance(child, ast.Name) and isinstance(child.ctx, ast.Store):
            names.add(child.id)
    return names
