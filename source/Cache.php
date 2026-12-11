<?php

namespace fmihel\base;

/**
 * Статический кэш значений.
 *
 * Используется для кэширования структуры таблиц и первичных ключей.
 */
class Cache
{
    private static $caches = [];

    public static function cache(array $key, $callback, bool $refresh = false)
    {
        $key = serialize($key);

        if ($refresh || !array_key_exists($key, self::$caches)) {
            self::$caches[$key] = $callback();
        }

        return self::$caches[$key];
    }

    public static function free()
    {
        self::$caches = [];
    }

}
