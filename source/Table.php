<?php

namespace fmihel\base;

use fmihel\base\exceptions\BaseException;
use fmihel\console;

class Table
{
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

        // первичный ключ не обновляем
        self::excludePrimary($param, $table, $alias);

        $types = Base::fieldsInfo($table, $alias, 'types');
        $keys  = self::filterFields($data, $types, $param);
        $set   = self::buildSet($keys);

        if ($set) {
            $q = "update `$table` set $set where $where";

            if ($param['log']) {
                console::log($q);
            }

            self::execute($q, $data, $param, $alias, $coding);
        }
    }

    public static function insert(array $param)
    {
        $param = array_merge([
            'table'   => '',      // имя таблицы
            'data'    => [],      // данные для ввода (именованый список)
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

        // если индекс задан исключим его из данных к сохранению
        self::excludePrimary($param, $table, $alias);

        $types  = Base::fieldsInfo($table, $alias, 'types');
        $keys   = self::filterFields($data, $types, $param);
        $fields = self::buildFields($keys);
        $values = self::buildValues($keys);

        if ($fields) {
            $q = "insert into `$table` ($fields) values ($values)";
            if ($param['log']) {
                console::log($q);
            }

            return self::execute($q, $data, $param, $alias, $coding, true);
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

        $keys   = self::filterFields($data, $types, $param);
        $fields = self::buildFields($keys); // Часть для INSERT (поля)
        $values = self::buildValues($keys); // Часть для INSERT (значения)
        $update = self::buildUpdate($keys, $INDEX); // Часть для ON DUPLICATE KEY UPDATE

        if ($fields) {

            $q = "INSERT INTO `$table` ($fields) VALUES ($values)";
            if ($update !== '') {
                $q .= " ON DUPLICATE KEY UPDATE $update";
            }

            if ($param['log']) {
                console::log($q);
            }

            return self::execute($q, $data, $param, $alias, $coding, true);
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
        if ($param['log']) {
            console::log($q);
        }

        if ($param['execute']) {
            Base::query($q, $alias);
        }

    }

    /** получаем главный ключ таблицы */
    public static function getPrimary(string $table, string $alias): string
    {
        return Cache::cache([__METHOD__,$table, $alias], function () use ($table, $alias) {

            $q = "SELECT COLUMN_NAME
                    FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
                    WHERE TABLE_SCHEMA = DATABASE()
                    AND TABLE_NAME = ?
                AND CONSTRAINT_NAME = 'PRIMARY'";

            try {
                $stmt = Base::prepare($q, $alias);
                $r    = Base::execute($stmt, [$table]);
                $row  = Base::read($r);
                $id   = $row['COLUMN_NAME'] ?? '';

            } finally {
                if ($r) {
                    mysqli_free_result($r);
                }
                if ($stmt) {
                    $stmt->close();
                }
            }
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

    /**
     * Добавляет первичный ключ таблицы в список исключений ($param['exclude']).
     */
    private static function excludePrimary(array &$param, string $table, string $alias): void
    {
        $INDEX = self::getPrimary($table, $alias);
        if (!empty($INDEX)) {
            $param['exclude'][] = $INDEX;
        }
    }

    /**
     * Возвращает список полей из $data, прошедших проверку типов и фильтры include/exclude.
     *
     * @return string[]
     */
    private static function filterFields(array $data, array $types, array $param): array
    {
        $keys = [];
        foreach ($data as $key => $val) {
            if (isset($types[$key]) && self::_incexc($key, $param)) {
                $keys[] = $key;
            }
        }
        return $keys;
    }

    /** формирует набор для `set`: `key1`=?key1,`key2`=?key2 */
    private static function buildSet(array $keys): string
    {
        $set = '';
        foreach ($keys as $key) {
            $set .= ($set ? ',' : '') . "`$key`=?$key";
        }
        return $set;
    }

    /** формирует список полей для insert: `key1`,`key2` */
    private static function buildFields(array $keys): string
    {
        $fields = '';
        foreach ($keys as $key) {
            $fields .= ($fields ? ',' : '') . "`$key`";
        }
        return $fields;
    }

    /** формирует список значений для insert: ?key1,?key2 */
    private static function buildValues(array $keys): string
    {
        $values = '';
        foreach ($keys as $key) {
            $values .= ($values ? ',' : '') . "?$key";
        }
        return $values;
    }

    /** формирует часть ON DUPLICATE KEY UPDATE, исключая первичный ключ: `key1`=?key1 */
    private static function buildUpdate(array $keys, string $INDEX): string
    {
        $update = '';
        foreach ($keys as $key) {
            if ($key !== $INDEX) {
                $update .= ($update ? ',' : '') . "`$key`=?$key";
            }
        }
        return $update;
    }

    /**
     * Выполняет подготовленный запрос с учетом кодировки соединения.
     *
     * @return int insert_id при $returnId = true, иначе -1
     */
    private static function execute(string $q, array $data, array $param, string $alias, string $coding, bool $returnId = false): int
    {
        $id = -1;

        if (!$param['execute']) {
            return $id;
        }

        $prevCoding = Base::charSet($alias);
        Base::charSet($alias, $coding);

        $res = null;
        try {
            $res = Base::prepare($q, $alias);
            Base::execute($res, $data);

            if ($returnId) {
                $id = $res->stmt()->insert_id;
            }
        } finally {
            if ($res) {
                $res->close();
            }
            if ($prevCoding) {
                Base::charSet($alias, $prevCoding);
            }
        }

        return $id;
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
