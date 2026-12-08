<?php

namespace fmihel\base;

trait Cache
{
    private static $caches = [];

    public static function cache(array $key, $callback, bool $refresh = false)
    {
        $key = serialize($key);

        if ($refresh || ! isset(self::$caches[$key])) {
            self::$caches[$key] = $callback();
        }

        return self::$caches[$key];
    }

    public static function cache_update(array $key, $data)
    {
        $key                = serialize($key);
        self::$caches[$key] = $data;
    }

    public static function cache_clear(array $key = [])
    {
        $key = serialize($key);
        unset(self::$caches[$key]);
    }

    public static function cache_free()
    {
        self::$caches = [];
    }

}
