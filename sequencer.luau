--!strict
const MAX_ID = 2 ^ 53
const STATE_KEY = table.freeze({})
const CANCELLED = "cancelled"

local global_id = 0

type Handle = {
	thread: thread,
	done: boolean,
	success: boolean,
	results: { [number]: any, n: number },
	waiters: { [thread]: boolean },
}

export type SequenceEnv<T = {}> = {
	read id: number,
	read data: T,
	read running: boolean,
	read cancel: (SequenceEnv<T>) -> (),
	read on_cancel: (SequenceEnv<T>, (SequenceEnv<T>) -> ()) -> (),
}

type SequenceItem<T, A...> = { read SequenceItem<T, A...> } | (SequenceEnv<T>, A...) -> ...SequenceItem<T, A...>?

local function get_next<T, A...>(...: SequenceItem<T, A...>?): SequenceItem<T, A...>?
	local count = select("#", ...)
	if count <= 1 then
		return (...)
	end
	local actions = {}
	for i = 1, count do
		local action = select(i, ...)
		if action then
			table.insert(actions, action)
		end
	end
	return actions
end

local function run<T, A...>(sequence: SequenceItem<T, A...>?, env: SequenceEnv<T>, ...: A...)
	while sequence ~= nil and env.running do
		if type(sequence) == "table" then
			for _, child in sequence do
				if not env.running then
					break
				end
				run(child, env, ...)
			end
			return
		end
		sequence = get_next(sequence(env, ...))
	end
end

local function join(handle: Handle)
	if not handle.done then
		local waiter = coroutine.running()
		handle.waiters[waiter] = true
		repeat
			coroutine.yield()
		until handle.done
		handle.waiters[waiter] = nil
	end
	return table.unpack(handle.results, 1, handle.results.n)
end

local function wake_waiters(waiters: { [thread]: boolean })
	for waiter in waiters do
		if coroutine.status(waiter) == "suspended" then
			task.spawn(waiter)
		end
	end
	table.clear(waiters)
end

local function finish(handle: Handle, success: boolean, message: string?)
	if handle.done then
		return
	end
	handle.results = table.pack(message)
	handle.success = success
	handle.done = true
	if next(handle.waiters) then
		task.defer(wake_waiters, handle.waiters)
	end
end

local function stop_current()
	task.defer(task.cancel, coroutine.running())
	coroutine.yield()
end

local spawning: { thread | false } = {}
local function start(worker: thread, ...: any)
	local slot = #spawning + 1
	spawning[slot] = coroutine.running()
	task.spawn(worker, ...)
	local cancelled = spawning[slot] == false
	table.remove(spawning, slot)
	if cancelled then
		stop_current()
	end
end

local function stop_worker(worker: thread)
	local slot = table.find(spawning, worker)
	if slot then
		spawning[slot] = false
	elseif coroutine.status(worker) == "suspended" then
		task.cancel(worker)
	elseif coroutine.status(worker) == "normal" then
		task.defer(function()
			if coroutine.status(worker) == "suspended" then
				task.cancel(worker)
			end
		end)
	end
end

local function cleanup<T>(callback: (SequenceEnv<T>) -> (), env: SequenceEnv<T>)
	local ok, message = pcall(callback, env)
	if not ok then
		warn(message)
	end
end

type EnvState<T> = {
	running: boolean,
	workers: { [thread]: Handle },
	cleanups: { (SequenceEnv<T>) -> () },
}

local function state_of<T>(env: SequenceEnv<T>): EnvState<T>
	return (env :: any)._state(STATE_KEY)
end

local methods: { [string]: any } = {}
function methods.cancel<T>(env: SequenceEnv<T>)
	local state = state_of(env)
	if not state.running then
		return
	end
	state.running = false
	local current = coroutine.running()
	local cancelling_self = state.workers[current] ~= nil
	for worker, handle in state.workers do
		finish(handle, false, CANCELLED)
		if worker ~= current then
			stop_worker(worker)
		end
	end
	table.clear(state.workers)
	for _, callback in state.cleanups do
		cleanup(callback, env)
	end
	table.clear(state.cleanups)
	if cancelling_self then
		stop_current()
	end
end

function methods.on_cancel<T>(env: SequenceEnv<T>, callback: (SequenceEnv<T>) -> ())
	local state = state_of(env)
	if state.running then
		table.insert(state.cleanups, callback)
	else
		cleanup(callback, env)
	end
end

local function run_sequence_async<T, A...>(sequence: SequenceItem<T, A...>, env: SequenceEnv<T>, ...: A...): Handle
	local state = state_of(env)
	local handle: Handle
	local worker = coroutine.create(function(...)
		if state.running then
			local ok, message = pcall(run, sequence, env, ...)
			if not ok then
				local formatted, reason = pcall(tostring, message)
				finish(handle, false, if formatted then reason else "sequence failed")
			else
				finish(handle, true, nil)
			end
		else
			finish(handle, false, CANCELLED)
		end
		state.workers[handle.thread] = nil
	end)
	handle = { thread = worker, done = false, success = false, results = { n = 0 }, waiters = {} }
	state.workers[worker] = handle
	start(worker, ...)
	return handle
end

table.freeze(methods)
local env_mt = table.freeze({
	__index = function(env: SequenceEnv<any>, key: string): any
		if key == "running" then
			return state_of(env).running
		end
		return methods[key]
	end,
})

local function create_env<T>(extra: T & {}): SequenceEnv<T>
	global_id = (global_id % MAX_ID) + 1
	local state: EnvState<T> = { running = true, workers = {}, cleanups = {} }
	return table.freeze(setmetatable({
		id = global_id,
		data = extra,
		_state = function(key)
			assert(rawequal(key, STATE_KEY), "private sequence state")
			return state
		end,
	}, env_mt)) :: any
end

local function run_sequence<T, A...>(sequence: SequenceItem<T, A...>, env: SequenceEnv<T>, ...: A...): (boolean, string?)
	local handle = run_sequence_async(sequence, env, ...)
	local message = join(handle)
	return handle.success, message
end

local function join_all(...: Handle)
	for _, handle in { ... } do
		join(handle)
	end
end

return table.freeze({
	create_env = create_env,
	run_sequence = run_sequence,
	run_sequence_async = run_sequence_async,
	join = join,
	join_all = join_all,
})
