<?php

namespace fmihel\base;

use fmihel\base\exceptions\BaseException;
use fmihel\console;

class Table
{
    use Cache;
    public static $lengthUUID = 32;
    public static $nameUUID   = 'UUID';


    /** обновление данных в таблице */
    public static function update(array $param)
    {
        $param = array_merge([
            'table'   => '',      // имя таблицы
            'data'    => [],      // данные для ввода (именованый список)
            'where'   => '',   // условие
            'alias'   => '',      // база
            'coding'  => '',      // кодировка
            'exclude' => [],      // список исключаемых имен из списка data
            'include' => [],      // список включаемых имен из списка data
            'log'     => false,   // если true, то выведем в лог получившийся запрос
            'execute' => true,    // true - выполнить запрос
        ], $param);

        $where = $param['where'];
        if (empty($where)) {
            throw new BaseException('where not defined');
        }

        $table  = $param['table'];
        $alias  = $param['alias'];
        $data   = Validate::keys($param['data'], $table, $alias);
        $coding = Base::option('coding', $param, $alias);

        $types = Base::fieldsInfo($table, $alias, 'types');

        $INDEX = self::getPrimary($table, $alias);
        if (!empty($INDEX)) {
            $param['exclude'][] = $INDEX;
        }


        $set = '';
        foreach ($data as $key => $val) {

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

                } finally {
                    if ($res) {
                        $res->close();
                    }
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
            'coding'  => '',  // кодировка
            'exclude' => [],      // список исключаемых имен из списка data
            'include' => [],      // список включаемых имен из списка data
            'log'     => false,   // если true, то выведем в лог получившийся запрос
            'execute' => true,          // true - выполнить запрос
        ], $param);

        $table  = $param['table'];
        $alias  = $param['alias'];
        $data   = Validate::keys($param['data'], $table, $alias);
        $coding = Base::option('coding', $param, $alias);

        $INDEX = self::getPrimary($table, $alias);

        // если индекс задан исключим его из данных к сохранению
        if (!empty($INDEX)) {
            $param['exclude'][] = $INDEX;
        }
        $types = Base::fieldsInfo($table, $alias, 'types');

        $fields = '';
        $values = '';
        foreach ($data as $key => $val) {

            if (isset($types[$key]) && self::_incexc($key, $param)) {
                $fields .= ($fields ? ',' : '') . "`$key`";
                $values .= ($values ? ',' : '') . "?$key";
            }
        }

        if ($fields) {
            $q = "insert into `$table` ($fields) values ($values)";
            if ($param['log']) {
                console::log($q);
            }

            if ($param['execute']) {
                $prevCoding = Base::charSet($alias);
                Base::charSet($alias, $coding);
                try {
                    $res = Base::prepare($q, $alias);
                    Base::execute($res, $data);
                    $id = $res->stmt()->insert_id;
                    return $id;
                } finally {
                    if ($res) {
                        $res->close();
                    }
                    if ($prevCoding) {
                        Base::charSet($alias, $prevCoding);
                    }
                };
            }
        }

        return -1;

    }
    /**
     * Выполняет INSERT ... ON DUPLICATE KEY UPDATE
     * Если запись с таким ключом есть - обновит, если нет - создаст.
     */
    public static function insertOrUpdate(array $param)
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

        $alias = $param['alias'];
        $table = $param['table'];
        $data  = Validate::keys($param['data'], $table, $alias);

        $coding = Base::option('coding', $param, $alias);
        $types  = Base::fieldsInfo($table, $alias, 'types');
        $INDEX  = self::getPrimary($table, $alias);

        $fields = ''; // Часть для INSERT (поля)
        $values = ''; // Часть для INSERT (значения)
        $update = ''; // Часть для ON DUPLICATE KEY UPDATE

        foreach ($data as $key => $val) {

            if (isset($types[$key]) && self::_incexc($key, $param)) {

                // Формируем части для вставки
                $fields .= ($fields ? ',' : '') . "`$key`";
                $values .= ($values ? ',' : '') . "?$key";

                // Формируем часть для обновления (исключаем первичный ключ)
                if ($key !== $INDEX) {
                    $update .= ($update ? ',' : '') . "`$key`=?$key" ;
                }
            }
        }

        if ($fields) {

            $q = "INSERT INTO `$table` ($fields) VALUES ($values)";
            if ($update !== '') {
                $q .= " ON DUPLICATE KEY UPDATE $update";
            }

            if ($param['log']) {
                console::log($q);
            }

            if ($param['execute']) {
                $prevCoding = Base::charSet($alias);
                Base::charSet($alias, $coding);
                try {
                    $res = Base::prepare($q, $alias);
                    Base::execute($res, $data);
                    $id = $res->stmt()->insert_id;
                    $res->close();
                    return $id;
                } finally {
                    if ($res) {
                        $res->close();
                    }

                    if ($prevCoding) {
                        Base::charSet($alias, $prevCoding);
                    }
                };
            }
        }

        return -1;
    }

    public static function delete(array $param)
    {
        $param = array_merge([
           'table'   => '',      // имя таблицы
           'where'   => '',   // условие
           'alias'   => '',      // база
           'log'     => false,   // если true, то выведем в лог получившийся запрос
           'execute' => true,    // true - выполнить запрос
        ], $param);

        $where = $param['where'];
        if (empty($where)) {
            throw new BaseException('where not defined');
        }

        $table = $param['table'];
        $alias = $param['alias'];

        $q = "delete from `$table` where $where";
        Base::query($q, $alias);

    }

    /** получаем главный ключ таблицы */
    public static function getPrimary(string $table, string $alias): string
    {
        return self::cache([__METHOD__,$table, $alias], function () use ($table, $alias) {

            $q = "SELECT COLUMN_NAME
                    FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
                    WHERE TABLE_SCHEMA = DATABASE()
                    AND TABLE_NAME = ?
                AND CONSTRAINT_NAME = 'PRIMARY'";
            $stmt = Base::prepare($q, $alias);
            $r    = Base::execute($stmt, [$table]);
            $row  = Base::read($r);
            $id   = $row['COLUMN_NAME'] ?? '';
            mysqli_free_result($r);
            $stmt->close();
            return $id;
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

        $hex  = bin2hex($data); // 32 символа, без дефисов
        $full = vsprintf('%s%s-%s-%s-%s-%s%s%s', str_split($hex, 4));

        if ($count < 36) {
            return substr($hex, 0, $count);   // компактный вариант
        }
        return $full;                          // стандартный UUID (36)

    }



}
