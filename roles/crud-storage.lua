local errors = require('errors')

local crud = require('crud')
local common_role_utils = require('crud.common.roles')
local common_utils = require('crud.common.utils')

local TarantoolRoleConfigurationError = errors.new_class('TarantoolRoleConfigurationError', {capture_stack = false})

local tarantool_version = rawget(_G, '_TARANTOOL')
TarantoolRoleConfigurationError:assert(
    common_utils.tarantool_supports_config_get_inside_roles()
    and common_utils.tarantool_role_privileges_not_revoked(),
    ('Tarantool 3 role is not supported for Tarantool %s, use 3.0.2 or newer'):format(tarantool_version)
)

local function validate_enabled_on_sharding_storage()
    TarantoolRoleConfigurationError:assert(
        common_role_utils.is_sharding_role_enabled('storage'),
        'instance must be a sharding storage to enable roles.crud-storage'
    )
end

local function validate_thread_group(value)
    TarantoolRoleConfigurationError:assert(
        common_utils.tarantool_supports_threads(),
        '"readview_thread_group" field is not supported for Tarantool %s, use Tarantool 3.10.0 or newer',
        tarantool_version
    )
    local threads = require('threads')
    local info = threads.info()
    local exists = false
    for _, group in ipairs(info.groups) do
        if group.name == value then
            exists = true
            break
        end
    end
    TarantoolRoleConfigurationError:assert(
        exists,
        'Invalid "readview_thread_group" field value: %q is not defined',
        value
    )
end

local cfg_types = {
    readview_thread_group = 'string',
}

local cfg_values = {
    readview_thread_group = validate_thread_group,
}

local function validate_roles_cfg(roles_cfg)
    if roles_cfg == nil then
        return
    end

    TarantoolRoleConfigurationError:assert(
        type(roles_cfg) == 'table',
        'roles_cfg must be a table'
    )

    for name, value in pairs(roles_cfg) do
        TarantoolRoleConfigurationError:assert(
            cfg_types[name] ~= nil,
            'Unknown field %q', name
        )

        TarantoolRoleConfigurationError:assert(
            type(value) == cfg_types[name],
            'Invalid %q field type: expected %s, got %s',
            name, cfg_types[name], type(value)
        )

        if cfg_values[name] ~= nil then
            cfg_values[name](value)
        end
    end
end

local function validate(roles_cfg)
    validate_enabled_on_sharding_storage()

    validate_roles_cfg(roles_cfg)
end

local function apply(roles_cfg)
    crud.init_storage{async = true}
    crud.cfg_storage(roles_cfg)
end

local function stop()
    crud.stop_storage()
end

return {
    validate = validate,
    apply = apply,
    stop = stop,
}
