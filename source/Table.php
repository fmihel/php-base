<?php

namespace fmihel\base;

use fmihel\base\utils\Type;
use fmihel\console;

use function fmihel\base\utils\fieldTypeAsPrepare;

class Table
{
    use Cache;
    public static $lengthUUID = 32;
    public static $nameUUID   = 'UUID';


    /** обновление данных в таблице */
    public static function update(array $param = [])
    {
        $param = array_merge([
            'table'   => '',      // имя таблицы
            'data'    => [],      // данные для ввода (именованый список)
            'where'   => '1>0',   // условие
            'alias'   => '',      // база
            'coding'  => '',      // кодировка
            'exclude' => [],      // список исключаемых имен из списка data
            'include' => [],      // список включаемых имен из списка data
            'log'     => false,   // если true, то выведем в лог получившийся запрос
            'execute' => true,    // true - выполнить запрос
        ], $param);

        $table  = $param['table'];
        $data   = $param['data'];
        $where  = $param['where'];
        $alias  = $param['alias'];
        $coding = Base::option('coding', $param, $alias);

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
            $q = "update `$table` set $set where $where";

            if ($param['log']) {
                console::log($q);
            }

            if ($param['execute']) {
                $prevCoding = Base::charSet($alias);
                Base::charSet($alias, $coding);

                try {
                    $res = Base::prepare($q, $alias);
                    Base::execute($res, $data);
                    $res->close();
                } finally {
                    if ($prevCoding) {
                        Base::charSet($alias, $prevCoding);
                    }
                }

            }
        }
    }

    public static function insert(array $param)
    {
        $param = array_merge([
            'table'   => '',      // имя таблицы
            'data'    => [],      // данные для ввода (именованый список)
            'where'   => '1>0',   // условие
            'alias'   => '',      // база
            'INDEX'   => '',      // имя поля - индекса
            'coding'  => '',  // кодировка
            'exclude' => [],      // список исключаемых имен из списка data
            'include' => [],      // список включаемых имен из списка data
            'log'     => false,   // если true, то выведем в лог получившийся запрос
            'execute' => true,          // true - выполнить запрос
        ], $param);

        $alias = $param['alias'];

        // если не задан индекс пробуем его вычислить
        if (empty($param['INDEX'])) {
            $param['INDEX'] = self::getPrimary($param['table'], $alias);
        }

        // если индекс задан исключим его из данных к сохранению
        if ($param['INDEX']) {
            $param['exclude'][] = $param['INDEX'];
        }

        $id = self::_insert($param);

        return $id;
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

        $alias  = $param['alias'];
        $coding = Base::option('coding', $param, $alias);

        // Определяем первичный ключ
        if (empty($param['INDEX'])) {
            $param['INDEX'] = self::getPrimary($param['table'], $param['base']);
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
            'alias'   => '',
            'coding'  => '',
            'exclude' => [],
            'include' => [],
            'log'     => false,
            'execute' => true,
        ], $param);

        $table  = $param['table'];
        $data   = $param['data'];
        $alias  = $param['alias'];
        $coding = Base::option('coding', $param, $alias);

        $types = Base::fieldsInfo($table, $alias, 'types');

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
            if ($param['log']) {
                console::log($q);
            }

            if ($param['execute']) {
                $prevCoding = Base::charSet($alias, $coding);
                Base::charSet($alias, $coding);
                try {
                    $res = Base::prepare($q, $alias);
                    Base::execute($res, $alias);
                    $id = $res->stmt()->insert_id;
                    $res->close();
                    return $id;
                } finally {

                    if ($prevCoding) {
                        Base::charSet($alias, $prevCoding);
                    }
                };
            }
        }

        return -1;


    }

    /** получаем главный ключ таблицы */
    public static function getPrimary(string $table, string $base): string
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


    /** получает UUID временный код */
    public static function uuid(int $count = -1)
    {
        if ($count < 0) {
            $count = self::$lengthUUID; // default 32
        }

        $data = random_bytes(16);

        // Устанавливаем версию 4 (0100)
        $data[6] = chr(ord($data[6]) & 0x0f | 0x40);
        // Устанавливаем вариант RFC 4122 (10xx)
        $data[8] = chr(ord($data[8]) & 0x3f | 0x80);

        $full = vsprintf('%s%s-%s-%s-%s-%s%s%s', str_split(bin2hex($data), 4));
        if ($count < 36) {
            return substr($full, 0, $count);
        };
        return $full;
    }


}
