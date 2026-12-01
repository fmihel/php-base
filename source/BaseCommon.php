<?php
namespace fmihel\base;

use fmihel\base\exceptions\MethodIsNotDefined;

class BaseCommon
{
    public static $default = [
        'coding' => 'utf8',
    ];

    public static function connect(string $server, string $user, string $pass, string $baseName, string $alias): bool
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    public static function disconnect(string $alias)
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    public static function query(string $sql, string $alias, array $param = [])
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    public static function ds(string $sql, string $alias, array $param = [])
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    public static function read($ds)
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    public static function value(string $sql, string $alias, array $param = [])
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    public static function startTransaction(string $alias)
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    public static function commit(string $alias)
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    public static function rollback(string $alias)
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

}
