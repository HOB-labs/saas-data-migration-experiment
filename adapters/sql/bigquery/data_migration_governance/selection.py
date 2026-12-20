"""Interactive dataset selection for normal Data Migration experiment runs."""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any


def choose_datasets(
    datasets: Mapping[str, Any] | Sequence[str],
    *,
    input_fn: Callable[[str], str] = input,
    output_fn: Callable[[str], None] = print,
) -> list[str]:
    """Prompt for one dataset or an explicit all-datasets choice.

    Command-line callers can bypass this function by supplying ``--dataset`` or
    ``--all-datasets``. No implicit all-datasets default is used for interactive
    normal runs.
    """
    keys = list(datasets.keys()) if isinstance(datasets, Mapping) else list(datasets)
    if not keys:
        raise ValueError("At least one dataset must be available for selection.")
    output_fn("\nSelect the dataset to migrate:")
    for index, key in enumerate(keys, start=1):
        label = datasets[key][1] if isinstance(datasets, Mapping) and isinstance(datasets[key], (tuple, list)) and len(datasets[key]) > 1 else key
        output_fn(f"  {index}. {key} — {label}")
    all_choice = len(keys) + 1
    output_fn(f"  {all_choice}. all — run all {len(keys)} datasets")
    while True:
        selected = input_fn(f"Enter choice [1-{all_choice}]: ").strip()
        try:
            numeric = int(selected)
        except ValueError:
            output_fn("Enter a number from the displayed menu.")
            continue
        if 1 <= numeric <= len(keys):
            return [keys[numeric - 1]]
        if numeric == all_choice:
            return keys
        output_fn("Enter a number from the displayed menu.")
