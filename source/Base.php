<?php

namespace fmihel\base;

use fmihel\base\exceptions\BaseException;
use fmihel\base\exceptions\BaseNotConnect;
use fmihel\base\exceptions\ParamNotDefined;
use Throwable;

/**
 * Реализация обёртки над расширением mysqli.
 *
 * Поддержка: PHP >= 7.4, mysqli + mysqlnd (MySQL / MariaDB).
 *
 * Подключение к базе ленивое: connect() только сохраняет параметры,
 * а реальное соединение происходит в connection(), который вызывается
 * в начале каждого метода, требующего работу с базой.
 */
class Base extends BaseCommon
{
    /** последняя перехваченная ошибка (для методов с $param['default']) */
    protected static $lastError = null;

    // =========================================================================
    // Подключение / отключение
    // =========================================================================

    /**
     * Реальное подключение к базе по алиасу.
     * Если соединение уже установлено — выходит сразу.
     * При неудаче бросает BaseNotConnect.
     */
    protected static function connection(string $alias)
    {
        if (static::connected($alias)) {
            return;
        }

        if (! isset(static::$connections[$alias])) {
            throw new BaseNotConnect($alias);
        }

        $conn = &static::$connections[$alias];

        $db = mysqli_init();
        if ($db === false) {
            throw new BaseNotConnect($alias);
        }

        $ok = @$db->real_connect(
            $conn['server'],
            $conn['user'],
            $conn['pass'],
            $conn['baseName'],
            $conn['port'],
            $conn['socket']
        );

        if ($ok === false) {
            throw new BaseNotConnect($alias);
        }

        $conn['db'] = $db;

        // установка кодировки (по умолчанию utf8)
        $coding = static::option('coding', [], $alias);
        if (! empty($coding)) {
            static::charSet($alias, $coding);
        }
    }

    /** Закрывает соединение по алиасу и сбрасывает состояние */
    public static function disconnect(string $alias)
    {
        if (static::connected($alias)) {
            @mysqli_close(static::$connections[$alias]['db']);
        }
        if (isset(static::$connections[$alias])) {
            static::$connections[$alias]['db']          = null;
            static::$connections[$alias]['charset']     = null;
            static::$connections[$alias]['transaction'] = 0;
        }
    }

    /**
     * Устанавливает кодировку соединения.
     * Если $coding === null — возвращает текущую кодировку.
     */
    public static function charSet(string $alias, $coding = null): string
    {
        return (string) static::invoke(function () use ($coding, $alias) {
            $conn = &static::$connections[$alias];

            if ($coding === null) {
                return $conn['charset'] ?? static::option('coding', [], $alias);
            }

            if (@mysqli_set_charset($conn['db'], $coding) === false) {
                throw new BaseException(mysqli_error($conn['db']), $alias);
            }
            $conn['charset'] = $coding;

        }, $alias);

    }

    // =========================================================================
    // Низкоуровневые запросы
    // =========================================================================

    /**
     * Выполнение простого запроса (без шаблонов).
     * Возвращает mysqli_result для выборок, либо true для модифицирующих запросов.
     */
    public static function query(string $sql, string $alias, array $param = [])
    {
        return static::invoke(function () use ($sql, $alias, $param) {

            $db = static::$connections[$alias]['db'];

            $result = @mysqli_query($db, $sql);

            if ($result === false) {
                return static::defaultResult($param, $alias);
                // throw new BaseException(mysqli_error($db), $alias);
            }

            return $result;
        }, $alias);
    }

    /**
     * Возвращает низкоуровневый DataSet (mysqli_result) для перебора строк:
     *   $ds = Base::ds($sql, $alias);
     *   while ($row = Base::read($ds)) { ... }
     */
    public static function ds(string $sql, string $alias, array $param = [])
    {
        return static::query($sql, $alias, $param);
    }

    /** Читает очередную строку из $ds (ассоциативный массив) или null в конце */
    public static function read($ds)
    {
        if ($ds instanceof \mysqli_result) {
            $row = mysqli_fetch_assoc($ds);
            return $row === false ? null : $row;
        }
        return null;
    }

    /** Перемещает указатель $ds на первую строку, возвращает $ds */
    public static function first($ds)
    {
        if ($ds instanceof \mysqli_result) {
            if (mysqli_num_rows($ds) > 0) {
                mysqli_data_seek($ds, 0);
            }
        }
        return $ds;
    }

    // =========================================================================
    // Высокоуровневые выборки (с поддержкой default / filter)
    // =========================================================================

    /**
     * Возвращает значение первого поля из запроса (или поля $param['field']).
     * Если результат пустой/ошибочный — возвращает $param['default'],
     * а если он не задан или равен self::EXCEPTION — бросает BaseException.
     */
    public static function value(string $sql, string $alias, array $param = [])
    {
        $result = static::tryQuery($sql, $alias, $param);

        if (! ($result instanceof \mysqli_result)) {
            return static::defaultResult($param, $alias);
        }

        try {
            $row = static::read($result);
        } catch (\Exception $e) {
            return static::defaultResult($param, $alias);
        } finally {
            mysqli_free_result($result);
        }

        if (! is_array($row) || count($row) === 0) {
            return static::defaultResult($param, $alias);
        }

        $field = $param['field'] ?? array_key_first($row);

        return $row[$field] ?? static::defaultResult($param, $alias);



    }

    /**
     * Возвращает первую строку запроса.
     * Если результат пустой/ошибочный — возвращает $param['default'],
     * а если он не задан или равен self::EXCEPTION — бросает BaseException.
     */
    public static function row(string $sql, string $alias, array $param = [])
    {
        $result = static::tryQuery($sql, $alias, $param);

        if (! ($result instanceof \mysqli_result)) {
            return static::defaultResult($param, $alias);
        }

        try {
            $row = static::read($result);
        } catch (\Exception $e) {
            return static::defaultResult($param, $alias);
        } finally {
            mysqli_free_result($result);
        }


        if (! is_array($row) || count($row) === 0) {
            return static::defaultResult($param, $alias);
        }

        return $row;
    }

    /**
     * Возвращает набор строк результата запроса.
     *
     * Если результат пустой/ошибочный — возвращает $param['default'] (обычно []),
     * а если он не задан или равен self::EXCEPTION — бросает BaseException.
     *
     * $param['filter'] может содержать функцию для форматирования каждой строки.
     * Функция принимает строку (асс. массив значений) и должна вернуть
     * изменённую строку, либо null — тогда строка не попадёт в результат.
     */
    public static function rows(string $sql, string $alias, array $param = []): array
    {
        $out = [];

        if (! array_key_exists('default', $param)) {
            $param['default'] = [];
        }

        $result = static::tryQuery($sql, $alias, $param);

        if (! ($result instanceof \mysqli_result)) {
            return static::defaultResult($param, $alias);
        }

        $filter = $param['filter'] ?? null;

        try {
            while (($row = static::read($result)) !== null) {
                if (is_callable($filter)) {
                    $row = $filter($row);
                }
                if ($row !== null) {
                    $out[] = $row;
                }
            }
        } catch (\Exception $e) {
            return static::defaultResult($param, $alias);
        } finally {
            mysqli_free_result($result);
        }

        if (count($out) === 0) {
            return static::defaultResult($param, $alias);
        }

        return $out;
    }

    // =========================================================================
    // Транзакции
    // =========================================================================

    /**
     * Открывает транзакцию.
     * Использует счётчик из $connections для контроля вложенности:
     * реальный START TRANSACTION выполняется только при первом входе.
     */
    public static function startTransaction(string $alias)
    {
        static::invoke(function () use ($alias) {
            $conn = &static::$connections[$alias];

            if ($conn['transaction'] == 0) {

                if (@mysqli_begin_transaction($conn['db']) === false) {
                    throw new BaseException(mysqli_error($conn['db']), $alias);
                }
                // if (@mysqli_query($conn['db'], 'START TRANSACTION') === false) {
                //     throw new BaseException(mysqli_error($conn['db']), $alias);
                // }
            }
            $conn['transaction']++;
        }, $alias);

    }

    /** Подтверждает транзакцию (COMMIT выполняется при обнулении счётчика) */
    public static function commit(string $alias)
    {
        static::invoke(function () use ($alias) {
            $conn = &static::$connections[$alias];

            if ($conn['transaction'] > 0) {
                $conn['transaction']--;

                if ($conn['transaction'] == 0) {

                    if (@mysqli_commit($conn['db']) === false) {
                        throw new BaseException(mysqli_error($conn['db']), $alias);
                    }
                    // if (@mysqli_query($conn['db'], 'COMMIT') === false) {
                    //     throw new BaseException(mysqli_error($conn['db']), $alias);
                    // }
                }
            }
        }, $alias);

    }

    /** Откатывает транзакцию целиком и сбрасывает счётчик */
    public static function rollback(string $alias)
    {
        static::invoke(function () use ($alias) {
            $conn = &static::$connections[$alias];

            if ($conn['transaction'] > 0) {
                $conn['transaction']--;
                if ($conn['transaction'] === 0) {

                    if (@mysqli_rollback($conn['db']) === false) {
                        throw new BaseException(mysqli_error($conn['db']), $alias);
                    }
                }
                // if (@mysqli_query($conn['db'], 'ROLLBACK') === false) {
                //     throw new BaseException(mysqli_error($conn['db']), $alias);
                // }
            }
        }, $alias);

    }

    // =========================================================================
    // Подготовленные запросы
    // =========================================================================

    /**
     * Подготавливает запрос и возвращает объект-обёртку PreparedStatement
     * для последующего execute().
     *
     * $templateOrStmt — шаблон-запрос или уже подготовленный PreparedStatement.
     *   - строка: запрос подготавливается заново;
     *   - PreparedStatement: подготовка не выполняется, но параметры
     *     $MeanValue перепривязываются к нему (повторное использование
     *     шаблона с новыми данными).
     *
     * Шаблон поддерживает два стиля вставки:
     *   1) позиционный:  insert into users (name,age) values (?,?)
     *   2) именованный:  insert into users (name,age) values (?name,?age)
     *
     * $MeanValue — именованный хеш-массив [Поле => Значение], по которому
     * подставляются параметры. Для именованного стиля ключи сопоставляются
     * с именами плейсхолдеров, для позиционного — значения берутся в порядке
     * ключей массива. Найденный порядок фиксируется в PreparedStatement и
     * используется при всех последующих execute().
     * Тип (i,s,d,b) определяется автоматически.
     *
     * Алиас подключения берётся из параметра $alias.
     */
    public static function prepare($templateOrStmt, array $MeanValue, string $alias, array $param = []): PreparedStatement
    {
        // повторное использование: перепривязываем значения к существующей обёртке
        // (порядок подстановки уже зафиксирован при первом prepare)
        if ($templateOrStmt instanceof PreparedStatement) {
            return $templateOrStmt->bind($MeanValue);
        }

        $order = [];
        $sql   = static::inject($templateOrStmt, $MeanValue, $order);

        $stmt = static::invoke(function () use ($sql, $alias) {
            $db = static::$connections[$alias]['db'];

            $stmt = @mysqli_prepare($db, $sql);
            if ($stmt === false) {
                throw new BaseException(mysqli_error($db), $alias);
            }

            return $stmt;
        }, $alias);

        return (new PreparedStatement($stmt, $alias))->bind($MeanValue, $order);
    }

    /**
     * Выполняет подготовленный запрос (обёртку PreparedStatement).
     * Необязательный именованный $MeanValue позволяет перепривязать параметры
     * перед выполнением; порядок подстановки берётся из первого prepare().
     * Для выборок возвращает mysqli_result, иначе true.
     * При ошибке бросает BaseException.
     */
    public static function execute($stmt, array $MeanValue = [])
    {
        if (! ($stmt instanceof PreparedStatement)) {
            throw new BaseException('execute: stmt is not valid');
        }

        return $stmt->execute($MeanValue);
    }

    // =========================================================================
    // Внутренние помощники
    // =========================================================================

    /**
     * Функциональная обёртка для выполнения логики методов, зависящих от mysqli.
     *
     * На время выполнения $method временно отключает автоматический выброс
     * исключений mysqli (mysqli_report) и восстанавливает прежний режим
     * (report_mode) после завершения. Возвращает результат $method.
     *
     * $method вызывается без аргументов; необходимые данные передаются
     * через use (...).
     *
     * @param  callable $method
     * @return mixed
     */
    public static function invoke($method, string $alias)
    {
        $driver       = new \mysqli_driver();
        $previousMode = $driver->report_mode;

        if ($previousMode !== MYSQLI_REPORT_OFF) {
            mysqli_report(MYSQLI_REPORT_OFF);
        }

        static::connection($alias);

        try {
            return $method();
        } finally {

            if ($previousMode !== MYSQLI_REPORT_OFF) {
                mysqli_report($previousMode);
            }
        }
    }

    /**
     * Безопасный query для методов с поддержкой default:
     * при ошибке SQL возвращает false (перехватывая BaseException),
     * чтобы вызвавший метод применил $param['default'].
     */
    public static function tryQuery(string $sql, string $alias, array $param)
    {
        try {

            static::$lastError = null;
            return static::query($sql, $alias, array_merge($param, ['default' => static::EXCEPTION]));

        } catch (BaseException $e) {
            static::$lastError = $e;
            return false;
        }
    }

    /**
     * Разрешает значение по умолчанию для пустого/ошибочного результата.
     * Если default не задан или равен self::EXCEPTION — бросает BaseException.
     */
    public static function defaultResult(array $param, string $alias)
    {
        $default = static::option('default', $param, $alias);

        if ($default === self::EXCEPTION) {
            if (static::$lastError instanceof BaseException) {
                $error             = static::$lastError;
                static::$lastError = null;
                throw $error;
            }
            throw new BaseException('empty result');
        }

        return $default;
    }

    /**
     * Заменяет плейсхолдеры шаблона на '?' и собирает порядок ключей
     * $MeanValue в $order. Именованные плейсхолдеры приводятся к позиционным.
     *
     * $order фиксирует, в каком порядке значения $MeanValue должны быть
     * привязаны к позиционным плейсхолдерам и используется дальше при
     * каждом execute().
     */
    public static function inject(string $template, array $MeanValue, array &$order): string
    {
        $order = [];

        // именованный стиль: ?name, ?age
        if (preg_match('/\?[a-zA-Z_][a-zA-Z0-9_]*/', $template)) {
            return (string) preg_replace_callback(
                '/\?([a-zA-Z_][a-zA-Z0-9_]*)/',
                function ($m) use ($MeanValue, &$order) {
                    $key = $m[1];
                    if (! array_key_exists($key, $MeanValue)) {
                        throw new ParamNotDefined($key);
                    }
                    $order[] = $key;
                    return '?';
                },
                $template
            );
        }

        // позиционный стиль: порядок задаётся порядком ключей $MeanValue
        foreach ($MeanValue as $key => $v) {
            $order[] = $key;
        }

        return $template;
    }

}
