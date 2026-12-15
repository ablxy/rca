"""Per-case call metadata. Never serialize callback inputs or raw errors."""
import json
import os
from datetime import datetime, timezone
from time import monotonic

from langchain_core.callbacks import BaseCallbackHandler


def error_fields(error):
    while isinstance(error, BaseExceptionGroup):
        error = error.exceptions[0]
    fields = {"error_type": type(error).__name__}
    status = getattr(error, "status_code", None)
    if type(status) is int:
        fields["http_status"] = status
    return fields


class CallLog(BaseCallbackHandler):
    run_inline = True

    def __init__(self, path):
        self.path = path
        self.started = {}

    def write(self, event, **fields):
        entry = {"time": datetime.now(timezone.utc).isoformat(), "event": event, **fields}
        with os.fdopen(os.open(self.path, os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o600),
                       "a", encoding="utf8") as log:
            log.write(json.dumps(entry, ensure_ascii=False) + "\n")

    def start(self, kind, name, run_id, parent_run_id):
        self.started[run_id] = (name, monotonic())
        self.write(f"{kind}.start", name=name, run_id=str(run_id),
                   parent_run_id=str(parent_run_id) if parent_run_id else None)

    def finish(self, kind, run_id, **fields):
        started = self.started.pop(run_id, None)
        if started is not None:
            name, start = started
            self.write(kind, name=name, run_id=str(run_id),
                       duration_ms=round((monotonic() - start) * 1000), **fields)

    def on_chat_model_start(self, serialized, messages, *, run_id, parent_run_id=None, **kwargs):
        metadata = kwargs.get("metadata") or {}
        self.start("model", metadata.get("ls_model_name", kwargs.get("name", "chat")),
                   run_id, parent_run_id)

    def on_llm_end(self, response, *, run_id, **kwargs):
        tool_calls = []
        for generation in response.generations:
            for item in generation:
                message = getattr(item, "message", None)
                for call in getattr(message, "tool_calls", []):
                    tool_calls.append(call["name"])
        self.finish("model.end", run_id, requested_tools=tool_calls)

    def on_llm_error(self, error, *, run_id, **kwargs):
        self.finish("model.error", run_id, **error_fields(error))

    def on_tool_start(self, serialized, input_str, *, run_id, parent_run_id=None, **kwargs):
        self.start("tool", serialized["name"], run_id, parent_run_id)

    def on_tool_end(self, output, *, run_id, **kwargs):
        self.finish("tool.end", run_id, status=getattr(output, "status", "success"))

    def on_tool_error(self, error, *, run_id, **kwargs):
        self.finish("tool.error", run_id, **error_fields(error))
