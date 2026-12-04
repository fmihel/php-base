<?php

namespace fmihel\base;

use fmihel\console;

class Table
{
    /** обновление данных в таблице */
    public static function update(array $param = [])
    {
        $param = array_merge([
            'table'     => '',      // имя таблицы
            'data'      => [],      // данные для ввода (именованый список)
            'where'     => '1>0',   // условие
            'alias'     => '',      // база
            'coding'    => 'utf8',  // кодировка
            'exclude'   => [],      // список исключаемых имен из списка data
            'include'   => [],      // список включаемых имен из списка data
            'log'       => false,   // если true, то выведем в лог получившийся запрос
            'execute'   => true,    // true - выполнить запрос
        ], $param);

        $table  = $param['table'];
        $data   = $param['data'];
        $where  = $param['where'];
        $alias   = $param['alias'];
        $coding = $param['coding'];

        $types = Base::fieldsInfo($table, $alias, 'types');

        $set = '';
        foreach ($data as $key => $val) {

            if (gettype($val) === 'array') {
                $data[$key] = $val[0];
            }

            if (isset($types[$key]) && self::_incexc($key, $param)) {
                $set .= ($set ? ',' : '') . "`$key`=?$key";
            }
        }
        if ($set) {
            $q   = "update `$table` set $set where $where";

            if ($param['log']) {
                console::log($q);
            }

            if ($param['execute']) {
                $res = Base::prepare($q, $data, $alias, [ 'coding' => $coding ]);
                Base::execute($res);
            }
        }
    }

    public static function insert(array $param)
    {

        $param = array_merge([
            'table'     => '',      // имя таблицы
            'data'      => [],      // данные для ввода (именованый список)
            'where'     => '1>0',   // условие
            'alias'     => '',      // база
            'INDEX'     => '',      // имя поля - индекса
            'coding'    => 'utf8',  // кодировка
            'exclude'   => [],      // список исключаемых имен из списка data
            'include'   => [],      // список включаемых имен из списка data
            'log'       => false,   // если true, то выведем в лог получившийся запрос
            'execute'   => true,    // true - выполнить запрос
        ], $param);

        // если не задан индекс пробуем его вычислить
        if (empty($param['INDEX'])) {
            $param['INDEX'] = self::get_primary($param['table'], $param['base']);
        }

        // если индекс задан исключим его из данных к сохранению
        if ($param['INDEX']) {
            $param['exclude'][] = $param['INDEX'];
        }

        $UUID = false;
        if (! isset($param['data']['UUID'])) {
            $fields = Base::fieldsInfo($param['table'], $param['base']);
            $UUID   = array_search('UUID', $fields) !== false ? Base::uuid() : false;

            if ($UUID) {
                $param['data']['UUID'] = $UUID;
            }
        } else {
            $UUID = $param['data']['UUID'];
        }

        self::_insert($param);

        if ($UUID && $param['execute']) {
            $q = "select " . $param['INDEX'] . " from `" . $param['table'] . "` where UUID='" . $UUID . "'";
            return Base::value($q, $param['base'], ['default' => -1]);
        }

        return -1;
    }
    /** AI generated
     * Выполняет INSERT ... ON DUPLICATE KEY UPDATE
     * Если запись с таким ключом есть - обновит, если нет - создаст.
     */
    public static function insertOrUpdate(array $param)
    {
        $param = array_merge([
            'table'   => '',
            'data'    => [],
            'base'    => 'msgs',
            'coding'  => 'utf8',
            'INDEX'   => '',
            'exclude' => [],
            'include' => [],
            'log'     => false,
            'execute' => true,
        ], $param);

        // Определяем первичный ключ
        if (empty($param['INDEX'])) {
            $param['INDEX'] = self::get_primary($param['table'], $param['base']);
        }

        // Подготовка UUID как в методе insert
        $UUID = false;
        if (! isset($param['data']['UUID'])) {
            $fields = Base::fieldsInfo($param['table'], $param['base']);
            $UUID   = array_search('UUID', $fields) !== false ? Base::uuid() : false;
            if ($UUID) {
                $param['data']['UUID'] = $UUID;
            }
        }

        $table  = $param['table'];
        $data   = $param['data'];
        $base   = $param['base'];
        $coding = $param['coding'];
        $index  = $param['INDEX'];
        $types  = Base::fieldsInfo($table, $base, 'types');

        $fields = ''; // Часть для INSERT (поля)
        $values = ''; // Часть для INSERT (значения)
        $update = ''; // Часть для ON DUPLICATE KEY UPDATE

        foreach ($data as $key => $val) {
            $as_is = false;
            if (gettype($val) === 'array') {
                $val   = $val[0];
                $as_is = true;
            }

            if (isset($types[$key]) && self::_incexc($key, $param)) {
                $preparedVal = self::prepare_value($val, $types[$key], $as_is, $base);

                // Формируем части для вставки
                $fields .= ($fields ? ',' : '') . "`$key`";
                $values .= ($values ? ',' : '') . $preparedVal;

                // Формируем часть для обновления (исключаем первичный ключ)
                if ($key !== $index) {
                    $update .= ($update ? ',' : '') . "`$key`=" . $preparedVal;
                }
            }
        }

        if ($fields) {
            $q = "INSERT INTO `$table` ($fields) VALUES ($values) ON DUPLICATE KEY UPDATE $update";

            if ($param['log']) {
                console::log($q);
            }

            if ($param['execute']) {
                Base::query($q, $base, $coding);

                // Если был UUID, возвращаем ID вставленной/обновленной записи
                if ($UUID) {
                    $q_val = "SELECT " . $index . " FROM `" . $table . "` WHERE UUID='" . $UUID . "'";
                    return Base::value($q_val, $base, ['default' => -1]);
                }
            }
        }

        return -1;
    }

    private static function _insert(array $param = [])
    {
        $param = array_merge([
            'table'   => '',
            'data'    => [],
            'base'    => 'msgs',
            'coding'  => 'utf8',
            'exclude' => [],
            'include' => [],
            'log'     => false,
            'execute' => true,
        ], $param);

        $table  = $param['table'];
        $data   = $param['data'];
        $base   = $param['base'];
        $coding = $param['coding'];

        $types = Base::fieldsInfo($table, $base, 'types');

        if ($param['method'] === 'prepare') {
            $fields = '';
            $values = '';
            foreach ($data as $key => $val) {

                if (gettype($val) === 'array') {
                    $data[$key] = $val[0];
                }

                if (isset($types[$key]) && self::_incexc($key, $param)) {
                    $fields .= ($fields ? ',' : '') . $key;
                    $values .= ($values ? ',' : '') . "?$key";
                }
            }
            if ($fields) {
                $q = "insert into `$table` ($fields) values ($values)";

                $res = Base::preparing($q, $data, $types);

                if ($param['log']) {
                    console::log($res['sql']);
                }
                if ($param['execute']) {
                    Base::execute($res, $base, $coding);
                }
            }

        } else {

            $fields = '';
            $values = '';
            foreach ($data as $key => $val) {
                $as_is = false;
                if (gettype($val) === 'array') {
                    $val   = $val[0];
                    $as_is = true;
                }

                if (isset($types[$key]) && self::_incexc($key, $param)) {
                    // $es = '';
                    // if (! $as_is) {
                    //     if ($types[$key] === 'string' || $types[$key] === 'blob') {
                    //         $es = "'";
                    //     }
                    //     if ($types[$key] === 'date') {
                    //         if (self::validSQLDateTime($val)) {
                    //             $es = "'";
                    //         }
                    //     }
                    // }
                    $fields .= ($fields ? ',' : '') . $key;
                    // $values .= ($values ? ',' : '') . $es . Base::real_escape($val, $base) . $es;
                    $values .= ($values ? ',' : '') . self::prepare_value($val, $types[$key], $as_is, $base);

                }
            }
            if ($fields) {
                $q = "insert into `$table` ($fields) values ($values)";

                if ($param['log']) {
                    console::log($q);
                }
                if ($param['execute']) {
                    Base::query($q, $base, $coding);
                }
            }
        }
    }

    public static function get_fields_types(string $table, array $fields, string $base): array
    {
        $types = Base::fieldsInfo($table, $base);
        $out   = [];

        if (Type::get($fields) === 'assoc') {
            foreach ($fields as $field => $val) {
                $out[] = self::_typeToShort($types[$field]);
            }
        } else {
            foreach ($fields as $field) {
                $out[] = self::_typeToShort($types[$field]);
            }
        }
        return $out;
    }

    /** получаем главный ключ таблицы */
    public static function get_primary(string $table, string $base): string
    {

        return self::cache([$table, $base], function () use ($table, $base) {

            $q = "SELECT COLUMN_NAME
                    FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
                    WHERE TABLE_NAME = '$table'
                    AND CONSTRAINT_NAME = 'PRIMARY';
            ";

            return Base::value($q, $base, ['default' => '', 'coding' => 'utf8']);
        });

    }
    private static function _incexc(string $field, array $param): bool
    {
        return (
            (empty($param['include']) || array_search($field, $param['include']) !== false)
            &&
            (empty($param['exclude']) || array_search($field, $param['exclude']) === false)
        );
    }

    public static function _typeToShort(string $vt): string
    {
        if ($vt === 'string' || $vt === 's') {
            return 's';
        }

        if (($vt === 'int') || ($vt === 'integer') || ($vt === 'i')) {
            return 'i';
        }

        if (($vt === 'float') || ($vt === 'double') || ($vt === 'f') || ($vt === 'd')) {
            return 'd';
        }

        if (($vt === 'blob') || ($vt === 'b')) {
            return 'b';
        }

        return 's';
    }

    private static function validSQLDateTime($date): bool
    {
        $regs = [
            '/^\s*\d?\d?\d?\d-[0-1]?\d-[0-3]?\d\s+[0-2]?\d:\d?\d:\d?\d\s*$/m',
            '/^\s*\d?\d?\d?\d-[0-1]?\d-[0-3]?\d\s*$/m',
            '/^\s*[0-2]?\d:\d?\d:\d?\d\s*$/m',
        ];

        foreach ($regs as $reg) {
            if (preg_match($reg, $date)) {
                return true;
            }
        }

        return false;
    }

    private static function prepare_value($value, string $type, bool $as_is, string $base)
    {

        if (! $as_is && ! is_null($value)) {
            $es = '';
            if ($type === 'string' || $type === 'blob') {
                $es = "'";
            }
            if ($type === 'date') {
                if (self::validSQLDateTime($value)) {
                    $es = "'";
                }
            }
            return $es . Base::real_escape($value, $base) . $es;
        }

        return is_null($value) ? 'NULL' : $value;
    }

}
