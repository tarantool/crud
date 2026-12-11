local fiber = require('fiber')

local spaces = {}

spaces.SPACES = {
    memtx = '_crud_idempotency',
    vinyl = '_crud_idempotency_vinyl',
}

local MARKER_FORMAT = {
    {name = 'key', type = 'string', is_nullable = false},
    {name = 'bucket_id', type = 'unsigned', is_nullable = false},
    {name = 'applied_max', type = 'unsigned', is_nullable = true},
    {name = 'expires_at', type = 'number', is_nullable = false},
}

-- The ddl module validates every space with a bucket_id field or a bucket_id
-- index against its sharding metadata (ddl.get_schema() -> ddl.set_schema()
-- rounds included). Register the marker spaces as sharded by bucket_id, they
-- are moved between buckets together with the data by the vshard rebalancer.
--
-- WORKAROUND: tarantool/ddl (<= 1.7.x) has no public API to set sharding
-- metadata for an existing space, and its metadata spaces are user data that
-- anyone may truncate or rebuild (user DDL tooling, migrations) — ddl never
-- restores metadata for existing spaces. Registration is therefore made
-- self-healing: ensure_ddl_sharding_metadata() is idempotent and spaces.ensure()
-- re-runs on every crud storage (re)init (role/module reload included), so a
-- wiped registration is restored on the next reinit. Note this cannot detect
-- a wipe in between reinits: box.space:truncate() fires no on_replace trigger
-- and does not bump the schema version.
-- TODO: drop the workaround once tarantool/ddl provides a public API for
-- registering sharding metadata (upstream issue to be filed).
-- When the ddl module has not created its metadata spaces yet, create the
-- sharding key one with the very format ddl uses: ddl.set_schema() creates
-- it with if_not_exists, so it is reused as is.
local DDL_SHARDING_KEY_SPACE = '_ddl_sharding_key'
local DDL_SHARDING_KEY_FORMAT = {
    {name = 'space_name', type = 'string', is_nullable = false},
    {name = 'sharding_key', type = 'array', is_nullable = false},
}

local function ensure_ddl_sharding_metadata(name)
    if box.space[DDL_SHARDING_KEY_SPACE] == nil then
        box.schema.space.create(DDL_SHARDING_KEY_SPACE, {
            format = DDL_SHARDING_KEY_FORMAT,
            if_not_exists = true,
        })
        box.space[DDL_SHARDING_KEY_SPACE]:create_index('space_name', {
            type = 'TREE',
            unique = true,
            parts = {{'space_name', 'string', is_nullable = false}},
            if_not_exists = true,
        })
    end
    if box.space[DDL_SHARDING_KEY_SPACE]:get{name} == nil then
        box.space[DDL_SHARDING_KEY_SPACE]:insert{name, {'bucket_id'}}
    end
end

-- Vinyl does not support DDL when WAL is disabled (Tarantool before 3.0
-- aborts the instance with "Vinyl does not support DDL if wal_mode = 'none'"),
-- so the vinyl marker space is created only with a persistent WAL.
local function is_vinyl_available()
    return box.cfg.wal_mode ~= 'none'
end

local function ensure_space(name, engine)
    box.schema.space.create(name, {
        engine = engine,
        format = MARKER_FORMAT,
        if_not_exists = true,
    })
    box.space[name]:create_index('primary', {
        type = 'TREE',
        unique = true,
        parts = {{'key', 'string'}, {'bucket_id', 'unsigned'}},
        if_not_exists = true,
    })
    -- The vshard rebalancer moves markers together with the data bucket.
    box.space[name]:create_index('bucket_id', {
        type = 'TREE',
        unique = false,
        parts = {{'bucket_id', 'unsigned'}},
        if_not_exists = true,
    })
    -- Ordered scan of the expired markers.
    box.space[name]:create_index('expires_at', {
        type = 'TREE',
        unique = false,
        parts = {{'expires_at', 'number'}},
        if_not_exists = true,
    })
end

-- Create the marker spaces on a master, wait for them on a replica.
-- Mirrors crud/schema.lua schema.init().
function spaces.ensure()
    ::init_start::
    if not box.info.ro then
        for engine, name in pairs(spaces.SPACES) do
            if engine ~= 'vinyl' or is_vinyl_available() then
                ensure_space(name, engine)
                ensure_ddl_sharding_metadata(name)
            end
        end
    else
        while box.space[spaces.SPACES.memtx] == nil
              or (is_vinyl_available()
                  and box.space[spaces.SPACES.vinyl] == nil) do
            fiber.sleep(0.05)
            if not box.info.ro then
                goto init_start
            end
        end
    end
end

function spaces.get(engine)
    return box.space[spaces.SPACES[engine]]
end

return spaces
