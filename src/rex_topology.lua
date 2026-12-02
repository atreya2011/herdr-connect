local TERMINAL = "com.superlogical.terminal"

local function must(result, err)
  if result == nil then
    error(err)
  end
  return result
end

local function emit(entry)
  print(must(rex.json.encode(entry)))
end

local function call(session_id, block_id, method)
  return must(rex.call("block.method", { session_id = session_id, block_id = block_id, method = method }))
end

local function own_status(session_id, block_id)
  for _, record in ipairs(call(session_id, block_id, "program_status").records or {}) do
    if (record.id or "") == "" then
      return { state = record.state, app = record.app }
    end
  end
end

for _, session in ipairs(must(rex.call("session.list")).sessions or {}) do
  local id = session.session_id
  emit({ kind = "session", session_id = id, label = session.label or "" })
  local view = must(rex.call("session.attach", { session_id = id })).view
  for _, window in ipairs(view.windows or {}) do
    emit({ kind = "window", session_id = id, window_id = window.window_id, label = window.label or "" })
    for _, layer in ipairs(window.layers or {}) do
      for _, block in ipairs(layer.blocks or {}) do
        if block.creator_name == TERMINAL then
          local foreground = call(id, block.block_id, "process").foreground
          emit({
            kind = "terminal",
            session_id = id,
            window_id = window.window_id,
            block_id = block.block_id,
            status = own_status(id, block.block_id),
            foreground = foreground and { pid = foreground.pid, cwd = foreground.cwd },
          })
        end
      end
    end
  end
  must(rex.call("session.detach", { session_id = id }))
end
