"""Select rollback storage for private, serial publication."""

from dataclasses import dataclass


MODES = ("staging", "checkpoint", "lazy", "batch", "auto")


@dataclass(frozen=True)
class ReplayStorageCosts:
    staging_s: float
    checkpoint_s: float


def select_storage(mode, costs, ready, read_only):
    if mode == "batch":
        return "batch" if ready > 1 else "lazy"
    if mode != "auto":
        return mode
    if read_only or costs is None:
        return "lazy"
    if ready > 1 and costs.checkpoint_s <= ready * costs.staging_s:
        return "batch"
    return "lazy" if costs.checkpoint_s <= costs.staging_s else "staging"
