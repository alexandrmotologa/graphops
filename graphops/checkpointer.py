"""Custom LangGraph BaseCheckpointSaver backed by Supabase Postgres or SQLite WAL."""

from __future__ import annotations

import base64
import json
from collections.abc import AsyncIterator, Iterator, Sequence
from typing import Any

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import (
    BaseCheckpointSaver,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    CheckpointTuple,
    get_checkpoint_id,
)

from graphops.authority import CURRENT_SCHEMA_VERSION, upcast_checkpoint_state
from graphops.config import DEFAULT_DEMO_WORKSPACE
from graphops.state import StateDelta
from graphops.store import GraphOpsStore


def _encode_typed(serde: Any, value: Any) -> tuple[str, str]:
    type_tag, raw_bytes = serde.dumps_typed(value)
    return type_tag, base64.b64encode(raw_bytes).decode("ascii")


def _decode_typed(serde: Any, type_tag: str, b64_data: str) -> Any:
    raw_bytes = base64.b64decode(b64_data.encode("ascii")) if b64_data else b""
    return serde.loads_typed((type_tag, raw_bytes))


def _sanitize_for_json(obj: Any) -> Any:
    try:
        return json.loads(json.dumps(obj, default=str))
    except Exception:
        return {}


def hydrate_state_blobs(
    store: GraphOpsStore,
    workspace_id: str,
    state: dict[str, Any] | None,
) -> dict[str, Any]:
    """Resolve {'$blob_ref': '<hash>'} pointers produced by checkpoint compaction."""
    if not isinstance(state, dict):
        return {}
    hydrated = dict(state)
    for key, value in list(hydrated.items()):
        if isinstance(value, dict) and "$blob_ref" in value and len(value) == 1:
            blob_hash = str(value["$blob_ref"])
            blob_data = store.get_state_blob(workspace_id, blob_hash)
            if blob_data is not None:
                hydrated[key] = blob_data
    return hydrated


def compute_state_deltas(prev_state: dict[str, Any] | None, curr_state: dict[str, Any]) -> list[StateDelta]:
    """Compute sorted field-level deltas between two consecutive checkpoint states."""
    before = prev_state or {}
    deltas: list[StateDelta] = []
    all_keys = sorted(set(before.keys()) | set(curr_state.keys()))
    for key in all_keys:
        if key in ("workspace_id",):
            continue
        in_before = key in before
        in_after = key in curr_state
        if not in_before and in_after:
            deltas.append(StateDelta(field=key, kind="added", before=None, after=curr_state[key]))
        elif in_before and not in_after:
            deltas.append(StateDelta(field=key, kind="removed", before=before[key], after=None))
        elif json.dumps(before[key], sort_keys=True, default=str) != json.dumps(
            curr_state[key], sort_keys=True, default=str
        ):
            deltas.append(
                StateDelta(field=key, kind="changed", before=before[key], after=curr_state[key])
            )
    return deltas


class GraphOpsCheckpointSaver(BaseCheckpointSaver):
    """Stores LangGraph typed checkpoints alongside JSON state snapshots for UI inspection."""

    def __init__(self, store: GraphOpsStore) -> None:
        super().__init__()
        self.store = store

    @staticmethod
    def _extract_ids(config: RunnableConfig) -> tuple[str, str, str]:
        configurable = config.get("configurable") or {}
        thread_id = str(configurable.get("thread_id") or "")
        checkpoint_ns = str(configurable.get("checkpoint_ns") or "")
        workspace_id = str(configurable.get("workspace_id") or DEFAULT_DEMO_WORKSPACE)
        return workspace_id, thread_id, checkpoint_ns

    def _row_to_tuple(
        self,
        workspace_id: str,
        thread_id: str,
        row: dict[str, Any],
        *,
        include_writes: bool = True,
    ) -> CheckpointTuple:
        checkpoint_ns = str(row.get("checkpoint_ns") or "")
        checkpoint_id = str(row["checkpoint_id"])
        parent_id = row.get("parent_checkpoint_id")

        checkpoint: Checkpoint = _decode_typed(
            self.serde, str(row["checkpoint_type"]), str(row["checkpoint_b64"])
        )
        if isinstance(checkpoint, dict) and isinstance(checkpoint.get("channel_values"), dict):
            checkpoint = {
                **checkpoint,
                "channel_values": hydrate_state_blobs(
                    self.store,
                    workspace_id,
                    upcast_checkpoint_state(checkpoint["channel_values"]),
                ),
            }
        metadata: CheckpointMetadata = _decode_typed(
            self.serde, str(row["metadata_type"]), str(row["metadata_b64"])
        )
        pending_writes: list[tuple[str, str, Any]] = []
        if include_writes:
            write_rows = self.store.list_writes(workspace_id, thread_id, checkpoint_ns, checkpoint_id)
            pending_writes = [
                (
                    str(w["task_id"]),
                    str(w["channel"]),
                    _decode_typed(self.serde, str(w["value_type"]), str(w["value_b64"])),
                )
                for w in write_rows
            ]
        cfg: RunnableConfig = {
            "configurable": {
                "workspace_id": workspace_id,
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint_id,
            }
        }
        parent_cfg: RunnableConfig | None = (
            {
                "configurable": {
                    "workspace_id": workspace_id,
                    "thread_id": thread_id,
                    "checkpoint_ns": checkpoint_ns,
                    "checkpoint_id": str(parent_id),
                }
            }
            if parent_id
            else None
        )
        return CheckpointTuple(
            config=cfg,
            checkpoint=checkpoint,
            metadata=metadata,
            parent_config=parent_cfg,
            pending_writes=pending_writes,
        )

    def get_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        workspace_id, thread_id, checkpoint_ns = self._extract_ids(config)
        if not thread_id:
            return None
        target_id = get_checkpoint_id(config)
        rows = self.store.list_checkpoints(workspace_id, thread_id, checkpoint_ns, limit=200)
        if not rows:
            return None
        if target_id:
            for row in rows:
                if row["checkpoint_id"] == target_id:
                    return self._row_to_tuple(workspace_id, thread_id, row)
            return None
        return self._row_to_tuple(workspace_id, thread_id, rows[-1])

    def list(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> Iterator[CheckpointTuple]:
        if config is None:
            return
        workspace_id, thread_id, checkpoint_ns = self._extract_ids(config)
        if not thread_id:
            return
        rows = self.store.list_checkpoints(workspace_id, thread_id, checkpoint_ns, limit=200)
        # LangGraph expects reverse chronological order from list()
        before_id = get_checkpoint_id(before) if before else None
        count = 0
        for row in reversed(rows):
            if before_id and row["checkpoint_id"] >= before_id:
                continue
            tup = self._row_to_tuple(
                workspace_id,
                thread_id,
                row,
                include_writes=(row is rows[-1]),
            )
            if filter and not all(tup.metadata.get(k) == v for k, v in filter.items()):
                continue
            yield tup
            count += 1
            if limit is not None and count >= limit:
                break

    def put(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        workspace_id, thread_id, checkpoint_ns = self._extract_ids(config)
        parent_id = get_checkpoint_id(config)
        checkpoint_id = str(checkpoint["id"])
        step_index = int(metadata.get("step", 0) or 0) + 1
        step_index = max(0, step_index)

        channel_values = checkpoint.get("channel_values") or {}
        state_json = _sanitize_for_json(channel_values)
        state_json["schema_version"] = CURRENT_SCHEMA_VERSION
        visited = state_json.get("visited_nodes") or []
        if isinstance(visited, list) and visited:
            node_name = str(visited[-1])
        else:
            src = str(metadata.get("source") or "")
            node_name = "initial_state" if src == "loop" else ("__start__" if src in ("input", "") else src)

        pending_interrupt = None
        if isinstance(state_json.get("pending_interrupt"), dict):
            pending_interrupt = state_json.get("pending_interrupt")

        stamped_metadata = dict(metadata) if isinstance(metadata, dict) else {}
        stamped_metadata.setdefault("schema_version", CURRENT_SCHEMA_VERSION)
        if state_json.get("graph_version"):
            stamped_metadata.setdefault("graph_version", state_json["graph_version"])
        cp_type, cp_b64 = _encode_typed(self.serde, checkpoint)
        meta_type, meta_b64 = _encode_typed(self.serde, stamped_metadata)

        self.store.put_checkpoint(
            workspace_id=workspace_id,
            thread_id=thread_id,
            checkpoint_ns=checkpoint_ns,
            checkpoint_id=checkpoint_id,
            parent_checkpoint_id=str(parent_id) if parent_id else None,
            node_name=node_name,
            step_index=step_index,
            checkpoint_type=cp_type,
            checkpoint_b64=cp_b64,
            metadata_type=meta_type,
            metadata_b64=meta_b64,
            state_json=state_json,
            pending_interrupt=pending_interrupt,
            duration_ms=0,
        )
        return {
            "configurable": {
                "workspace_id": workspace_id,
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint_id,
            }
        }

    def put_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        workspace_id, thread_id, checkpoint_ns = self._extract_ids(config)
        checkpoint_id = get_checkpoint_id(config)
        if not thread_id or not checkpoint_id:
            return
        for idx, (channel, value) in enumerate(writes):
            v_type, v_b64 = _encode_typed(self.serde, value)
            self.store.put_write(
                workspace_id=workspace_id,
                thread_id=thread_id,
                checkpoint_ns=checkpoint_ns,
                checkpoint_id=str(checkpoint_id),
                task_id=str(task_id),
                idx=idx,
                channel=str(channel),
                value_type=v_type,
                value_b64=v_b64,
                task_path=str(task_path or ""),
            )

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        return self.get_tuple(config)

    async def alist(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[CheckpointTuple]:
        for item in self.list(config, filter=filter, before=before, limit=limit):
            yield item

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        return self.put(config, checkpoint, metadata, new_versions)

    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        self.put_writes(config, writes, task_id, task_path=task_path)

    def delete_thread(self, thread_id: str) -> None:
        # Explicit deletion is handled via store.delete_thread with workspace_id scope
        return None
