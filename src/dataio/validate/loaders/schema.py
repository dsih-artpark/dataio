from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml
from yaml.nodes import MappingNode, Node, ScalarNode, SequenceNode

from dataio.validate.contracts.models import DatasetManifest

# Limits on a manifest after every alias is written out in full. The largest real
# manifests have about 2,000 entries and 200,000 characters.
MAX_MANIFEST_ENTRIES = 50_000
MAX_MANIFEST_CHARACTERS = 5_000_000
MAX_MANIFEST_DEPTH = 100


def load_manifest(source: str | bytes | dict[str, Any] | DatasetManifest) -> DatasetManifest:
    if isinstance(source, DatasetManifest):
        return source
    if isinstance(source, dict):
        return DatasetManifest.model_validate(source)

    text = source.decode("utf-8") if isinstance(source, bytes) else _read_text(source)
    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError:
        raw = json.loads(text)
    if not isinstance(raw, dict):
        raise ValueError("manifest must deserialize to an object")
    return DatasetManifest.model_validate(raw)


def build_manifest_source_map(source: str | bytes | dict[str, Any] | DatasetManifest) -> dict[str, tuple[int, int]]:
    """Line and column of every manifest entry.

    Raises ValueError when the manifest is too large once its aliases are written
    out, so call this before load_manifest, which writes them out.
    """
    if isinstance(source, DatasetManifest) or isinstance(source, dict):
        return {}

    text = source.decode("utf-8") if isinstance(source, bytes) else _read_text(source)
    try:
        root = yaml.compose(text)
    except yaml.YAMLError:
        # load_manifest reads this as JSON, for example when it is indented with tabs.
        _measure_json(json.loads(text), "", _ManifestSize())
        return {}

    if root is None:
        return {}

    source_map: dict[str, tuple[int, int]] = {}
    _collect_yaml_paths(root, "", source_map, _ManifestSize())
    return source_map


class _ManifestSize:
    def __init__(self) -> None:
        self.entries = 0
        self.characters = 0

    def add(self, path: str, value: Any, depth: int) -> None:
        self.entries += 1
        self.characters += len(path)
        if isinstance(value, str):
            self.characters += len(value)
        if (
            self.entries > MAX_MANIFEST_ENTRIES
            or self.characters > MAX_MANIFEST_CHARACTERS
            or depth > MAX_MANIFEST_DEPTH
        ):
            raise ValueError("manifest is too large or too deeply nested")


def _measure_json(value: Any, prefix: str, size: _ManifestSize, depth: int = 1) -> None:
    if isinstance(value, dict):
        children = value.items()
    elif isinstance(value, list):
        children = enumerate(value)
    else:
        return
    for key, child in children:
        path = f"{prefix}.{key}"
        size.add(path, child, depth)
        _measure_json(child, path, size, depth + 1)


def _read_text(source: str) -> str:
    if "\n" in source or "\r" in source:
        return source
    path = Path(source)
    if path.exists():
        return path.read_text(encoding="utf-8")
    return source


def _collect_yaml_paths(
    node: Node,
    prefix: str,
    source_map: dict[str, tuple[int, int]],
    size: _ManifestSize,
    depth: int = 1,
) -> None:
    if isinstance(node, MappingNode):
        for key_node, value_node in node.value:
            if not isinstance(key_node, ScalarNode):
                raise ValueError("manifest keys must be plain text")
            key = str(key_node.value)
            path = f"{prefix}.{key}" if prefix else key
            size.add(path, value_node.value, depth)
            source_map[path] = (key_node.start_mark.line + 1, key_node.start_mark.column + 1)
            _collect_yaml_paths(value_node, path, source_map, size, depth + 1)
        return

    if isinstance(node, SequenceNode):
        for index, item_node in enumerate(node.value):
            path = f"{prefix}.{index}" if prefix else str(index)
            size.add(path, item_node.value, depth)
            source_map[path] = (item_node.start_mark.line + 1, item_node.start_mark.column + 1)
            _collect_yaml_paths(item_node, path, source_map, size, depth + 1)
