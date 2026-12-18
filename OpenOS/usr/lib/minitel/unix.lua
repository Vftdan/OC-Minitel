local event = require "event"
local computer = require "computer"
local thread = require "thread"
local process = require "process"

local pipeSignaled = false
local serverSignaled = false
local clientSignaled = false

event.listen("socket_written", function()
 pipeSignaled = false
end)

event.listen("socket_connect", function()
 serverSignaled = false
end)

event.listen("socket_accept", function()
 clientSignaled = false
end)

local function pipewrite(p, msg)
 if p.closed then
  return nil, "broken pipe"
 end
 table.insert(p._queue, msg)
 if not pipeSignaled then
  computer.pushSignal("socket_written")
  pipeSignaled = true
 end
 return true
end

local function pipeclose(p)
 p.closed = true
 -- wake up the reader
 if not pipeSignaled then
  computer.pushSignal("socket_written")
  pipeSignaled = true
 end
end

local function piperecv(p, timeout)
 local deadline = computer.uptime() + (timeout or math.huge)
 local msg = table.remove(p._queue, 1)
 while not msg and computer.uptime() < deadline do
  if p.closed then
   return nil, "closed"
  end
  event.pull(deadline - computer.uptime(), "socket_written")
  msg = table.remove(p._queue, 1)
 end
 return msg
end

local function endfound(buf, size)
 size = size or "*l"
 if type(size) == "number" then
  if #buf >= size then
   return size, size
  else
   return nil
  end
 end
 if size:sub(1, 1) == "*" then
  local kind = size:sub(2, 2)
  if kind == "a" then
   return nil
  elseif kind == "l" then
   return buf:find("\n")
  elseif kind == "L" then
   local pos = buf:find("\n")
   if pos then
    return pos, pos - 1
   end
   return pos
  elseif kind == "n" then
  end
  error(("unknown read pattern: %q"):format(size))
 end
 return buf:find(size)
end

local function piperead(p, size)
 local nonblock = type(size) == "number"
 while not endfound(p._unread, size) and not (nonblock and #p._unread > 0) do
  local chunk, reason = piperecv(p)
  if not chunk then
   if #p._unread == 0 then
    return nil, reason
   end
   break
  end
  p._unread = p._unread .. chunk
 end
 if #p._unread == 0 and p.closed then
  return nil, "closed"
 end
 local first, last = endfound(p._unread, size)
 first = first or #p._unread + 1
 last = last or first
 local result = p._unread:sub(1, first - 1)
 p._unread = p._unread:sub(last + 1)
 return result
end

local function pipe()
 return setmetatable({
  _queue = {},
  _unread = "",
  closed = false,
  recv = piperecv,
  read = piperead,
  write = pipewrite,
  close = pipeclose,
 })
end

local function duplexwrite(d, msg)
 return d._outgoing:write(msg)
end

local function duplexread(d, size)
 return d._ingoing:read(size)
end

local function duplexclose(d)
 d._ingoing:close()
 d._outgoing:close()
end

local duplexmeta = {}

function duplexmeta:__index(key)
 if key == "read" then
  return duplexread
 elseif key == "write" then
  return duplexwrite
 elseif key == "close" then
  return duplexclose
 elseif key == "closed" then
  return self._ingoing.closed and self._outgoing.closed
 end
end

local function duplex()
 local p1 = pipe()
 local p2 = pipe()
 local d1 = setmetatable({_outgoing = p1, _ingoing = p2}, duplexmeta)
 local d2 = setmetatable({_outgoing = p2, _ingoing = p1}, duplexmeta)
 return d1, d2
end

local ctlToIfc = setmetatable({}, {__mode = "k"})
local boundUnix = setmetatable({}, {__mode = "v"})

local function ctlaccept(ctl, timeout)
 local deadline = computer.uptime() + (timeout or math.huge)
 local ifc = ctlToIfc[ctl]
 local req
 while not ctl.closed and computer.uptime() < deadline do
  req = next(ifc._requests)
  if req then
   break
  end
  event.pull(deadline - computer.uptime(), "socket_connect")
 end
 if not req then
  return
 end
 ifc._requests[req] = nil
 local d1, d2 = duplex()
 process.addHandle(d1)
 req(d2)
 if not clientSignaled then
  computer.pushSignal("socket_accept")
  clientSignaled = true
 end
 return d1
end

local function ctlflisten(ctl, cb)
 thread.create(function()
  while not ctl.closed do
   local conn = ctlaccept(ctl)
   if conn then
    cb(conn)
   end
  end
 end)
end

local function ctlbind(ctl, addr)
 if boundUnix[addr] then
  return nil, "exists"
 end
 local ifc = ctlToIfc[ctl]
 boundUnix[addr] = ifc
end

local function ctlclose(ctl)
 local ifc = ctlToIfc[ctl]
 ctl.closed = true
 ifc.closed = true
end

local function ifcconnect(ifc, timeout)
 local deadline = computer.uptime() + (timeout or math.huge)
 local conn
 local function cb(x) conn = x end
 ifc._requests[cb] = true
 while not conn and not ifc.closed and computer.uptime() < deadline do
  if not serverSignaled then
   computer.pushSignal("socket_connect")
   serverSignaled = true
  end
  event.pull(deadline - computer.uptime(), "socket_accept")
 end
 if conn then
  process.addHandle(conn)
  return conn
 end
 if ifc.closed then
  return nil, "closed"
 end
 return nil, "timeout"
end

local function localsocket()
 local ctl = {
  accept = ctlaccept,
  bind = ctlbind,
  flisten = ctlflisten,
  close = ctlclose,
  closed = false,
 }
 local ifc = {
  _requests = {},
  connect = ifcconnect,
  closed = false,
 }
 ctlToIfc[ctl] = ifc
 process.addHandle(ctl)
 return ctl, ifc
end

local unix = {
 duplex = duplex,
 localsocket = localsocket,
}

function unix.open(addr)
 local ifc = boundUnix[addr]
 if not ifc then
  return nil, "does not exist"
 end
 return ifc:connect(30)
end

function unix.flisten(addr, cb)
 local server = localsocket()
 server:bind(addr)
 server:flisten(cb)
end

function unix.listen(addr)
 local server = localsocket()
 server:bind(addr)
 local conn = server:accept()
 server:close()
 return conn
end

return unix
