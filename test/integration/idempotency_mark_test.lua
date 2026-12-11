local t = require('luatest')

local helpers = require('test.helper')

local g = t.group('idempotency_mark', helpers.backend_matrix({
    {engine = 'memtx'},
    {engine = 'vinyl'},
}))

g.before_all(function(gg)
    helpers.start_default_cluster(gg, 'srv_idempotency')
end)

g.after_all(function(gg)
    helpers.stop_cluster(gg.cluster, gg.params.backend)
end)

g.before_each(function(gg)
    helpers.truncate_space_on_cluster(gg.cluster, 'customers')

    local res, err = gg.router.net_box:call(
        'crud.insert', {'customers', {1, box.NULL, 1000}})
    t.assert_equals(err, nil)
    t.assert_equals(res.rows[1][1], 1)
end)

-- Calls the process_payment stored procedure via the external crud.storage_call
-- API (the user path from ADR 4.5). On success returns the new balance, on an
-- idempotency rejection returns the error object returned by the procedure
-- as data (the transaction was rolled back).
local function call_process(gg, id, amount, idem)
    local res, err = gg.router.net_box:call('crud.storage_call', {
        'process_payment', {id, amount, idem},
        {space_name = 'customers', key = {id}},
    })
    t.assert_equals(err, nil)
    return res.returns[1]
end

local function get_balance(gg)
    local res, err = gg.router.net_box:call(
        'crud.get', {'customers', {1}})
    t.assert_equals(err, nil)
    return res.rows[1][3]
end

g.test_monotone_apply_and_duplicate = function(gg)
    local idem = {key = 'monotone-7', seq = 7, ttl = 3600}
    local balance = call_process(gg, 1, 100, idem)
    t.assert_equals(balance, 1100)

    -- The retry observes the committed marker through the error mark() returns.
    local err = call_process(gg, 1, 100, idem)
    t.assert_equals(err.class_name, 'IdempotencyDuplicateError')
    t.assert_equals(err.key, 'monotone-7')
    t.assert_equals(err.seq, 7)
    t.assert_equals(err.applied_max, 7)

    t.assert_equals(get_balance(gg), 1100) -- retry did not distort the DML
end

g.test_stale = function(gg)
    call_process(gg, 1, 100, {key = 'stale-7', seq = 7, ttl = 3600})
    local err = call_process(gg, 1, 100, {key = 'stale-7', seq = 6, ttl = 3600})
    t.assert_equals(err.class_name, 'IdempotencyStaleError')
    t.assert_equals(err.seq, 6)
    t.assert_equals(err.applied_max, 7)
    t.assert_equals(get_balance(gg), 1100)
end

g.test_mode_mismatch = function(gg)
    -- monotone marker, call without seq
    call_process(gg, 1, 100, {key = 'mode-mono-7', seq = 7, ttl = 3600})
    local err = call_process(gg, 1, 100, {key = 'mode-mono-7', ttl = 3600})
    t.assert_equals(err.class_name, 'IdempotencyModeMismatchError')
    t.assert_equals(err.mode, 'monotone')
    t.assert_equals(err.applied_max, 7)

    -- random marker, call with seq
    local ok = call_process(gg, 1, 100, {key = 'mode-rand', ttl = 3600})
    t.assert_equals(ok, 1200) -- 1100 after the monotone call + 100
    err = call_process(gg, 1, 100, {key = 'mode-rand', seq = 1, ttl = 3600})
    t.assert_equals(err.class_name, 'IdempotencyModeMismatchError')
    t.assert_equals(err.mode, 'random')
    t.assert_equals(err.applied_max, nil)
end

g.test_random_mode_duplicate = function(gg)
    local idem = {key = 'random-dup', ttl = 3600}
    local ok = call_process(gg, 1, 100, idem)
    t.assert_equals(ok, 1100)
    local err = call_process(gg, 1, 100, idem)
    t.assert_equals(err.class_name, 'IdempotencyDuplicateError')
    t.assert_equals(err.seq, nil)
    t.assert_equals(err.applied_max, nil)
end

g.test_ttl_expiry = function(gg)
    call_process(gg, 1, 100, {key = 'ttl-expiry', seq = 7, ttl = 2})
    gg.router.net_box:eval("require('fiber').sleep(3)")
    -- marker expired: the same (key, seq) applies anew
    local balance = call_process(gg, 1, 100, {key = 'ttl-expiry', seq = 7, ttl = 3600})
    t.assert_equals(balance, 1200)
end

g.test_mark_outside_transaction = function(gg)
    helpers.call_on_storages(gg.cluster, function(server)
        local class_name = server.net_box:eval([[
            local _, err = require('crud').idempotency.mark{
                key = 'k', bucket_id = 1, engine = 'memtx'}
            if err == nil then
                return nil
            end
            return err.class_name
        ]])
        t.assert_equals(class_name, 'IdempotencyError')
    end)
end

g.test_mark_on_router = function(gg)
    local class_name = gg.router.net_box:eval([[
        local _, err = require('crud').idempotency.mark{
            key = 'k', bucket_id = 1, engine = 'memtx'}
        if err == nil then
            return nil
        end
        return err.class_name
    ]])
    t.assert_equals(class_name, 'IdempotencyError')
end

g.test_bad_opts = function(gg)
    local bad = {
        {key = ''},
        {key = string.rep('a', 256)},
        {key = 'k', seq = -1},
        {key = 'k', seq = 1.5},
        {key = 'k', ttl = 0},
        {key = 'k', extra = 1},
        42,
    }
    for _, idem in ipairs(bad) do
        local err = call_process(gg, 1, 100, idem)
        t.assert_equals(err.class_name, 'IdempotencyError', idem)
    end
end

-- Both marker spaces (memtx and vinyl) are usable through the public
-- primitive: a mark() call routed to each engine succeeds on a storage master.
g.test_mark_both_engines = function(gg)
    helpers.call_on_storages(gg.cluster, function(server)
        local res = server.net_box:eval([[
            if box.info.ro then
                return {skip = true}
            end
            local result = {}
            for _, engine in ipairs({'memtx', 'vinyl'}) do
                box.begin()
                local ok, err = require('crud').idempotency.mark{
                    key = 'engine-' .. engine, bucket_id = 1, engine = engine}
                box.commit()
                result[engine] = ok and true or tostring(err)
            end
            return result
        ]])
        if res.skip then
            return
        end
        t.assert_equals(res.memtx, true, 'mark works for the memtx marker space')
        t.assert_equals(res.vinyl, true, 'mark works for the vinyl marker space')
    end)
end

g.test_marker_spaces_hidden_from_crud_schema = function(gg)
    local schema, err = gg.router.net_box:call('crud.schema')
    t.assert_equals(err, nil)
    t.assert_equals(schema['_crud_idempotency'], nil)
    t.assert_equals(schema['_crud_idempotency_vinyl'], nil)
end
