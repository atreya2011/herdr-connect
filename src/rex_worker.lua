local TERMINAL = "com.superlogical.terminal"
local UUID = "^" .. string.rep("%x", 8) .. ("%-" .. string.rep("%x", 4)):rep(3)
    .. "%-" .. string.rep("%x", 12) .. "$"

local function must(result, err)
  if result == nil then
    error(type(err) == "table" and rex.json.encode(err) or tostring(err))
  end
  return result
end

local function call(session_id, block_id, method)
  return must(rex.call("block.method", { session_id = session_id, block_id = block_id, method = method }))
end

local function is_session_id(value)
  return type(value) == "string" and value:match(UUID) ~= nil
end

local function claude_session(session_id, block_id)
  for _, record in ipairs(call(session_id, block_id, "program_resume_records").records or {}) do
    local command = record.reported_command or record.command
    if record.program == "claude" and command and command[2] == "--resume" and is_session_id(command[3]) then
      return command[3]
    end
  end
end

local function agent_status(session_id, block_id, foreground)
  local status, codex_session
  for _, record in ipairs(call(session_id, block_id, "program_status").records or {}) do
    if (record.id or "") == "" then
      status = { state = record.state, app = record.app }
    elseif record.id == "herdr-connect.session" and is_session_id(record.msg)
        and record.owner and foreground
        and record.owner.pid == foreground.pid and record.owner.name == foreground.name then
      codex_session = record.msg
    end
  end
  if status and status.app == "claude-code" then
    return status, claude_session(session_id, block_id)
  end
  if status and status.app == "codex" then
    return status, codex_session
  end
  return status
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
            local status, agent_session = agent_status(id, block.block_id, foreground)
            table.insert(entries, {
              kind = "terminal",
              session_id = id,
              window_id = window.window_id,
              block_id = block.block_id,
              status = status,
              cwd = foreground and foreground.cwd,
              agent_session = agent_session,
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
