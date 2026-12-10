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

        if ($refresh || ! isset(self::$caches[$key])) {
            self::$caches[$key] = $callback();
        }

        return self::$caches[$key];
    }

    public static function update(array $key, $data)
    {
        $key                = serialize($key);
        self::$caches[$key] = $data;
    }

    public static function free()
    {
        self::$caches = [];
    }

}
