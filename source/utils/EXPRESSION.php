<?php

/**
 * Функциональные значения (EXPRESSION).
 *
 * Значение поля таблицы можно обернуть в EXPRESSION(...), чтобы оно
 * подставлялось в результирующий SQL как есть, без параметризации.
 * Например:
 *
 *   Table::update([
 *       'table' => 'users',
 *       'data'  => ['NAME' => EXPRESSION('CURRENT_TIMESTAMP')],
 *       'where' => '`ID_USER` = 1',
 *   ]);
 *   // update `users` set `NAME`=CURRENT_TIMESTAMP where `ID_USER` = 1
 *
 * Реализация находится в namespace fmihel\base\utils (используется классом
 * Table). Ниже также объявляются одноимённые ГЛОБАЛЬНЫЕ функции-алиасы, а сам
 * файл регистрируется в composer.json (autoload.files), поэтому вызывать
 * EXPRESSION(...) можно без указания namespace.
 */

namespace fmihel\base\utils {

    use fmihel\base\exceptions\BaseException;

    /** Оборачивает значение как функциональное (попадает в SQL как есть) */
    function EXPRESSION($value): array
    {
        return ['-exp-' => $value];
    }

    /** Извлекает исходное значение из обёртки EXPRESSION */
    function UN_EXPRESSION(array $data)
    {
        if (isset($data['-exp-'])) {
            return $data['-exp-'];
        }
        throw new BaseException('data is not EXPRESSION');
    }

    /** Проверяет, является ли значение функциональным (обёрнутым в EXPRESSION) */
    function IS_EXPRESSION($data): bool
    {
        return gettype($data) === 'array' && isset($data['-exp-']);
    }
}

namespace {

    if (!function_exists('EXPRESSION')) {
        /** Оборачивает значение как функциональное (попадает в SQL как есть) */
        function EXPRESSION($value): array
        {
            return \fmihel\base\utils\EXPRESSION($value);
        }
    }

    if (!function_exists('IS_EXPRESSION')) {
        /** Проверяет, является ли значение функциональным (обёрнутым в EXPRESSION) */
        function IS_EXPRESSION($data): bool
        {
            return \fmihel\base\utils\IS_EXPRESSION($data);
        }
    }

    if (!function_exists('UN_EXPRESSION')) {
        /** Извлекает исходное значение из обёртки EXPRESSION */
        function UN_EXPRESSION(array $data)
        {
            return \fmihel\base\utils\UN_EXPRESSION($data);
        }
    }
}
