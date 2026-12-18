local errors = require('errors')

local BucketIDError = errors.new_class("BucketIDError", {capture_stack = false})
local GetReplicasetsError = errors.new_class('GetReplicasetsError', {capture_stack = false})

local const = require('crud.common.const')
local utils = require('crud.common.utils')
local dev_checks = require('crud.common.dev_checks')
local sharding_key_module = require('crud.common.sharding.sharding_key')
local sharding_metadata_module = require('crud.common.sharding.sharding_metadata')
local storage_metadata_cache = require('crud.common.sharding.storage_metadata_cache')
local sharding_utils = require('crud.common.sharding.utils')

local sharding = {}

function sharding.get_replicasets_by_bucket_id(vshard_router, bucket_id)
    local replicaset, err = vshard_router:route(bucket_id)
    if replicaset == nil then
        return nil, GetReplicasetsError:new("Failed to get replicaset for bucket_id %s: %s", bucket_id, err.err)
    end

    local replicaset_id = replicaset.id

    if replicaset_id == nil then
        return nil, GetReplicasetsError:new("Failed to get replicaset id for bucket_id %s replicaset", bucket_id)
    end

    return {
        [replicaset_id] = replicaset,
    }
end

function sharding.key_get_bucket_id(vshard_router, space_name, key, specified_bucket_id, timeout)
    dev_checks('table', 'string', '?', '?', '?number')

    if specified_bucket_id ~= nil then
        local err = sharding.validate_bucket_id(specified_bucket_id)
        if err ~= nil then
            return nil, err
        end

        return { bucket_id = specified_bucket_id }
    end

    local sharding_func_data, err = sharding_metadata_module.fetch_sharding_func_on_router(
        vshard_router, space_name, timeout)
    if err ~= nil then
        return nil, err
    end

    if sharding_func_data.value ~= nil then
        return {
            bucket_id = sharding_func_data.value(key),
            sharding_func_hash = sharding_func_data.hash,
        }
    end

    return { bucket_id = vshard_router:bucket_id_strcrc32(key) }
end

local function bucket_id_starts_pk(space)
    dev_checks('table')

    local primary_index_parts = space.index[0].parts

    local bucket_id_fieldno = utils.get_bucket_id_fieldno(space)

    return primary_index_parts[1].fieldno == bucket_id_fieldno
end

--- Fills the sharding (bucket_id) index first field with the computed bucket_id
-- when the sharding index is the primary index and bucket_id is box.NULL.
--
-- @param table space
--  Space reference used to detect sharding index layout.
-- @param ?table key
--  Key for the sharding index represented as a Lua table.
-- @param number bucket_id
--  Bucket id associated with the key.
function sharding.fill_bucket_id_pk(space, key, bucket_id)
    dev_checks('table', '?', 'number')

    if type(key) ~= 'table' then
        return
    end

    if not bucket_id_starts_pk(space) then
        return
    end

    local first_key_part = key[1]
    if first_key_part == nil or first_key_part == box.NULL then
        key[1] = bucket_id
    end
end

function sharding.key_set_and_return_bucket_id(vshard_router, space, key, specified_bucket_id)
    dev_checks('table', 'table', '?', '?')

    local space_name = space.name

    local sharding_key = key
    local sharding_key_hash = nil
    local skip_sharding_hash_check = nil

    if specified_bucket_id == nil then
        local primary_index = space.index[0]
        if primary_index == nil then
            return nil, BucketIDError:new("Cannot fetch primary index parts for space %q", space_name),
                const.NEED_SCHEMA_RELOAD
        end

        local sharding_key_data, err = sharding_metadata_module.fetch_sharding_key_on_router(vshard_router, space_name)
        if err ~= nil then
            return nil, err
        end

        sharding_key, err = sharding_key_module.extract_from_pk(
            vshard_router, space_name, sharding_key_data.value, primary_index.parts, key)
        if err ~= nil then
            return nil, err
        end

        sharding_key_hash = sharding_key_data.hash
    else
        skip_sharding_hash_check = true
    end

    local bucket_id_data, err = sharding.key_get_bucket_id(vshard_router, space_name, sharding_key, specified_bucket_id)
    if err ~= nil then
        return nil, err
    end

    -- When the sharding index (bucket_id) is the primary index, bucket_id can be
    -- part of the key.
    sharding.fill_bucket_id_pk(space, key, bucket_id_data.bucket_id)

    return {
        bucket_id = bucket_id_data.bucket_id,
        sharding_func_hash = bucket_id_data.sharding_func_hash,
        sharding_key_hash = sharding_key_hash,
        skip_sharding_hash_check = skip_sharding_hash_check,
    }, nil
end

function sharding.tuple_get_bucket_id(vshard_router, tuple, space, specified_bucket_id)
    if specified_bucket_id ~= nil then
        return { bucket_id = specified_bucket_id }
    end

    local sharding_index_parts = space.index[0].parts
    local sharding_key_data, err = sharding_metadata_module.fetch_sharding_key_on_router(vshard_router, space.name)
    if err ~= nil then
        return nil, err
    end
    if sharding_key_data.value ~= nil then
        sharding_index_parts = sharding_key_data.value.parts
    end
    local key = utils.extract_key(tuple, sharding_index_parts)

    local bucket_id_data, err = sharding.key_get_bucket_id(vshard_router, space.name, key, nil)
    if err ~= nil then
        return nil, err
    end

    return {
        bucket_id = bucket_id_data.bucket_id,
        sharding_func_hash = bucket_id_data.sharding_func_hash,
        sharding_key_hash = sharding_key_data.hash
    }
end

function sharding.validate_bucket_id(bucket_id, where)
    where = where or 'opts'

    if not utils.is_uint(bucket_id) or bucket_id < 1 then
        return BucketIDError:new(
                "Invalid bucket_id in %s: expected unsigned, got %s",
                where, type(bucket_id)
        )
    end
end

function sharding.tuple_set_and_return_bucket_id(vshard_router, tuple, space, specified_bucket_id)
    local bucket_id_fieldno, err = utils.get_bucket_id_fieldno(space)
    if err ~= nil then
        return nil, BucketIDError:new("Failed to get bucket ID fieldno: %s", err)
    end

    if tuple[bucket_id_fieldno] ~= nil then
        err = sharding.validate_bucket_id(tuple[bucket_id_fieldno], 'data')
        if err ~= nil then
            return nil, err
        end
    end

    if specified_bucket_id ~= nil then
        err = sharding.validate_bucket_id(specified_bucket_id)
        if err ~= nil then
            return nil, err
        end

        if tuple[bucket_id_fieldno] == nil then
            tuple[bucket_id_fieldno] = specified_bucket_id
        else
            if tuple[bucket_id_fieldno] ~= specified_bucket_id then
                return nil, BucketIDError:new(
                    "Tuple and opts.bucket_id contain different bucket_id values: %s and %s",
                    tuple[bucket_id_fieldno], specified_bucket_id
                )
            end
        end
    end

    local sharding_data = { bucket_id = tuple[bucket_id_fieldno] }

    if sharding_data.bucket_id == nil then
        sharding_data, err = sharding.tuple_get_bucket_id(vshard_router, tuple, space)
        if err ~= nil then
            return nil, err
        end
        tuple[bucket_id_fieldno] = sharding_data.bucket_id
    else
        sharding_data.skip_sharding_hash_check = true
    end

    return sharding_data
end

local function compare_sharding_hash(space_name, sharding_func_hash, sharding_key_hash,
                                     storage_func_hash, storage_key_hash)
    if storage_func_hash ~= sharding_func_hash or storage_key_hash ~= sharding_key_hash then
        local err_msg = ('crud: Sharding hash mismatch for space %s. ' ..
                         'Sharding info will be refreshed after receiving this error. ' ..
                         'Please retry your request.'
                        ):format(space_name)
        return nil, sharding_utils.ShardingHashMismatchError:new(err_msg)
    end

    return true
end

function sharding.check_sharding_hash(space_name, sharding_func_hash, sharding_key_hash, skip_sharding_hash_check)
    if skip_sharding_hash_check == true then
        return true
    end

    local storage_func_hash = storage_metadata_cache.get_sharding_func_hash(space_name)
    local storage_key_hash = storage_metadata_cache.get_sharding_key_hash(space_name)

    return compare_sharding_hash(space_name, sharding_func_hash, sharding_key_hash,
                                 storage_func_hash, storage_key_hash)
end

-- Same as check_sharding_hash, but checks the sharding hash against
-- the sharding metadata stored in the given read view rather than
-- the current sharding metadata.
function sharding.check_readview_sharding_hash(read_view, space_name, sharding_func_hash,
                                               sharding_key_hash, skip_sharding_hash_check)
    if skip_sharding_hash_check == true then
        return true
    end

    local storage_func_hash = storage_metadata_cache.get_readview_sharding_func_hash(read_view, space_name)
    local storage_key_hash = storage_metadata_cache.get_readview_sharding_key_hash(read_view, space_name)

    return compare_sharding_hash(space_name, sharding_func_hash, sharding_key_hash,
                                 storage_func_hash, storage_key_hash)
end

function sharding.result_needs_sharding_reload(err)
    return err.class_name == sharding_utils.ShardingHashMismatchError.name
end

function sharding.batching_result_needs_sharding_reload(errs, tuples_count)
    local sharding_errs_count = 0
    for _, err in ipairs(errs) do
        if err.class_name == sharding_utils.ShardingHashMismatchError.name then
            sharding_errs_count = sharding_errs_count + 1
        end
    end

    return sharding_errs_count == tuples_count
end

function sharding.wrap_method(vshard_router, method, space_name, ...)
    local i = 0

    local res, err, need_reload
    while true do
        res, err, need_reload = method(vshard_router, space_name, ...)

        if err == nil or need_reload ~= const.NEED_SHARDING_RELOAD then
            break
        end

        sharding_metadata_module.reload_sharding_cache(vshard_router, space_name)

        i = i + 1

        if i > const.SHARDING_RELOAD_RETRIES_NUM then
            break
        end
    end

    return res, err, need_reload
end

function sharding.wrap_method_for_spaces(vshard_router, method, space_names, ...)
    dev_checks('table', 'function', 'table')

    local i = 0

    local res, err, need_reload
    while true do
        res, err, need_reload = method(vshard_router, ...)

        if err == nil or need_reload ~= const.NEED_SHARDING_RELOAD then
            break
        end

        if next(space_names) ~= nil then
            sharding_metadata_module.reload_sharding_cache_for_spaces(vshard_router, space_names)
        end

        i = i + 1

        if i > const.SHARDING_RELOAD_RETRIES_NUM then
            break
        end
    end

    return res, err, need_reload
end

-- This wrapper assumes reload is performed inside the method and
-- expect ShardingHashMismatchError error to be thrown.
function sharding.wrap_select_method(vshard_router, method, space_name, ...)
    local i = 0

    local ok, res, err
    while true do
        ok, res, err = pcall(method, vshard_router, space_name, ...)

        if ok == true then
            break
        end

        -- Error thrown from merger casted to string,
        -- so the only way to identify it is string.find.
        local str_err = tostring(res)
        if (str_err:find(sharding_utils.ShardingHashMismatchError.name) == nil) then
            error(res)
        end

        -- Reload is performed inside the merger.

        i = i + 1

        if i > const.SHARDING_RELOAD_RETRIES_NUM then
            error(res)
        end
    end

    return res, err
end

--- Split tuples by replicaset for specified space
--
-- @function split_tuples_by_replicaset
--
-- @param table tuples
--  Tuples to split
--
-- @param table space
--  Specified space
--
-- @return[1] batches
--  Map where key is a replicaset id and value
--  is replicaset and table of tuples related to this replicaset
function sharding.split_tuples_by_replicaset(vshard_router, tuples, space, opts)
    dev_checks('table', 'table', 'table', {
        operations = '?table',
    })

    opts = opts or {}

    local batches = {}

    local sharding_func_hash = nil
    local sharding_key_hash = nil
    local skip_sharding_hash_check = true
    for i, tuple in ipairs(tuples) do
        local sharding_data, err = sharding.tuple_set_and_return_bucket_id(vshard_router, tuple, space)
        if err ~= nil then
            return nil, BucketIDError:new("Failed to get bucket ID: %s", err)
        end

        if sharding_data.sharding_func_hash ~= nil then
            sharding_func_hash = sharding_data.sharding_func_hash
        end

        if sharding_data.sharding_key_hash ~= nil then
            sharding_key_hash = sharding_data.sharding_key_hash
        end

        if sharding_data.skip_sharding_hash_check ~= true then
            skip_sharding_hash_check = false
        end

        local replicaset, err = vshard_router:route(sharding_data.bucket_id)
        if replicaset == nil then
            return nil, GetReplicasetsError:new(
                    "Failed to get replicaset for bucket_id %s: %s",
                    sharding_data.bucket_id, err.err)
        end

        local replicaset_id = replicaset.id
        if replicaset_id == nil then
            return nil, GetReplicasetsError:new(
                    "Failed to get replicaset id for bucket_id %s replicaset",
                    sharding_data.bucket_id)
        end

        local record_by_replicaset = batches[replicaset_id] or {
            replicaset = replicaset,
            tuples = {},
        }
        table.insert(record_by_replicaset.tuples, tuple)

        if opts.operations ~= nil then
            record_by_replicaset.operations = record_by_replicaset.operations or {}
            table.insert(record_by_replicaset.operations, opts.operations[i])
        end

        batches[replicaset_id] = record_by_replicaset
    end

    return {
        batches = batches,
        sharding_func_hash = sharding_func_hash,
        sharding_key_hash = sharding_key_hash,
        skip_sharding_hash_check = skip_sharding_hash_check,
    }
end

return sharding
