local TERMINAL = "com.superlogical.terminal"

local function must(result, err)
  if result == nil then
    error(type(err) == "table" and rex.json.encode(err) or tostring(err))
  end
  return result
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

local function topology()
  local entries = {}
  for _, session in ipairs(must(rex.call("session.list")).sessions or {}) do
    local id = session.session_id
    table.insert(entries, { kind = "session", session_id = id, label = session.label or "" })
    local view = must(rex.call("session.view", { session_id = id }))
    for _, window in ipairs(view.windows or {}) do
      table.insert(entries, { kind = "window", session_id = id, window_id = window.window_id, label = window.label or "" })
      for _, layer in ipairs(window.layers or {}) do
        for _, block in ipairs(layer.blocks or {}) do
          if block.creator_name == TERMINAL then
            local foreground = call(id, block.block_id, "process").foreground
            table.insert(entries, {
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
  end
  return #entries == 0 and "[]" or must(rex.json.encode(entries))
end

must(rex.call("session.attach_all", { event_scope = "session" }))

for line in io.lines() do
  local request = must(rex.json.decode(line))
  local response
  if request.name == "topology" then
    response = topology()
  elseif request.name == "session_of" then
    local result = must(rex.call("target.resolve", { queries = { request.args.block }, kinds = { "block" } })).results[1]
    if result.status ~= "resolved" then
      error("rex block " .. request.args.block .. ": " .. result.status)
    end
    response = must(rex.json.encode(result.target.session_id))
  else
    response = must(rex.json.encode(must(rex.call(request.name, request.args))))
  end
  io.write(response, "\n")
  io.flush()
end
