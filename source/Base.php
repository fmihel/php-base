<?php

namespace fmihel\base;

use fmihel\base\exceptions\BaseException;
use fmihel\base\exceptions\BaseNotConnect;
use fmihel\console;

use function fmihel\base\utils\fieldTypeAsPrepare;

require_once __DIR__.'/utils/fieldTypeAsPrepare.php';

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

    /** кэш структуры таблиц: [alias.'|'.table => full-массив из SHOW COLUMNS] */
    protected static $fieldsCache = [];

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

        $coding = static::option('coding', [], $alias);
        if (!empty($coding)) {
            static::_charSet($alias, $coding);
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

        // сбрасываем кэш структуры таблиц для этого соединения

        foreach (array_keys(static::$fieldsCache) as $key) {
            if (strpos($key, $alias . '|') === 0) {
                unset(static::$fieldsCache[$key]);
            }
        }
    }

    /**
     * Устанавливает кодировку соединения Если $coding !== null
     * Возвращает текущую кодировку.
     */
    public static function charSet(string $alias, $coding = null): string
    {
        return (string) static::invoke(function () use ($alias, $coding) {
            return static::_charSet($alias, $coding);
        }, $alias);

    }

    private static function _charSet(string $alias, $coding = null): string
    {
        $conn = &static::$connections[$alias];
        if ($coding === null) {
            return $conn['charset'] ?? static::option('coding', [], $alias);
        }

        if ($conn['charset'] !== $coding) {
            if (@mysqli_set_charset($conn['db'], $coding) === false) {
                throw new BaseException(mysqli_error($conn['db']), $alias);
            }
            $conn['charset'] = $coding;
        }
        return $coding;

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
     * Шаблон $template поддерживает один из двух стилей вставки
     * (смешивать стили в одном запросе нельзя):
     *   1) позиционный:  insert into users (name,age) values (?,?)
     *   2) именованный:  insert into users (name,age) values (?name,?age)
     *
     * Значения в prepare() не передаются — они привязываются позже в
     * execute() по $MeanValue. Стиль и порядок имён фиксируются здесь, при
     * подготовке, и далее используются при каждом execute().
     *
     * $alias — алиас подключения.
     *
     * @throws BaseException при неверном SQL или смешивании стилей плейсхолдеров
     */
    public static function prepare(string $template, string $alias): PreparedStatement
    {
        $names = [];
        $style = PreparedStatement::STYLE_POSITION;

        $sql = static::inject($template, $style, $names);

        $stmt = static::invoke(function () use ($sql, $alias) {
            $db = static::$connections[$alias]['db'];

            $stmt = @mysqli_prepare($db, $sql);
            if ($stmt === false) {
                throw new BaseException(mysqli_error($db), $alias);
            }

            return $stmt;
        }, $alias);

        return new PreparedStatement($stmt, $alias, $style, $names);
    }

    /**
     * Выполняет подготовленный запрос (обёртку PreparedStatement),
     * привязывая к нему данные из $MeanValue.
     *
     * Для именованного шаблона значения берутся по именам плейсхолдеров,
     * для позиционного — в порядке ключей $MeanValue.
     * Для выборок возвращает mysqli_result, иначе true.
     * При ошибке бросает BaseException.
     */
    public static function execute($stmt, array $MeanValue)
    {
        if (! ($stmt instanceof PreparedStatement)) {
            throw new BaseException('execute: stmt is not valid');
        }

        return $stmt->execute($MeanValue);
    }

    // =========================================================================
    // Информация о структуре таблиц
    // =========================================================================

    /**
     * Возвращает информацию о полях таблицы $table.
     *
     * Данные берутся запросом `SHOW COLUMNS FROM `$table`` и кэшируются
     * на уровне соединения $alias: повторный вызов без $refresh = true
     * не обращается к базе. Кэш сбрасывается при disconnect().
     *
     * $infoType задаёт форму результата:
     *   1) 'short' — простой список имён полей:
     *        ['ID_USER', 'NAME', 'AGE', 'LAST_MODIFY']
     *   2) 'types' — хеш [ИмяПоля => Тип]:
     *        ['ID_USER' => 'int(11)', 'NAME' => 'varchar(32)', ...]
     *   3) 'full'  — массив строк, как их вернул SHOW COLUMNS:
     *        [ ['Field'=>'ID_USER','Type'=>'int(11)','Null'=>'NO', ...,'prepare'=>'i'], ... ]
     *   4) 'prepare'  — список с сокращениями для prepare
     *        [ 'NAME1'=>'s','NAME2'=>'i'... ]
     *
     * Для любого значения $infoType, отличного от 'types' и 'full',
     * возвращается результат как для 'short'.
     *
     * @param string $table    имя таблицы
     * @param string $alias    алиас соединения
     * @param string $infoType 'short' | 'types' | 'full' | 'prepare'
     * @param bool   $refresh  true — перечитать из базы, минуя кэш
     * @return array
     *
     * @throws BaseException если таблица не существует или запрос завершился ошибкой
     */
    public static function fieldsInfo(string $table, string $alias, string $infoType = 'short', bool $refresh = false): array
    {

        $cacheKey = $alias . '|' . $table;

        // обращаемся к базе только при первом вызове или при принудительном обновлении
        if ($refresh || ! isset(static::$fieldsCache[$cacheKey])) {
            static::$fieldsCache[$cacheKey] = static::rows(
                'SHOW COLUMNS FROM `' . $table . '`',
                $alias,
                [
                    'default' => static::EXCEPTION,
                    'filter'  => function ($row) {
                        return array_merge($row, ['prepare' => fieldTypeAsPrepare($row['Type'])]);

                        // return $row;

                    }]
            );
        }

        $columns = static::$fieldsCache[$cacheKey];

        switch ($infoType) {
            case 'full':
                // полные строки SHOW COLUMNS (Field, Type, Null, Key, Default, Extra)
                return $columns;
            case 'types':
                // хеш [ИмяПоля => Тип]
                $out = [];
                foreach ($columns as $column) {
                    $out[$column['Field']] = $column['Type'];
                }
                return $out;
            case 'prepare':
                // хеш [ИмяПоля => Тип]
                $out = [];
                foreach ($columns as $column) {
                    $out[$column['Field']] = $column['prepare'];
                }
                return $out;
            case 'short':
            default:
                // просто список имён полей
                return array_column($columns, 'Field');
        }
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
    private static function invoke($method, string $alias, array $param = [])
    {
        $driver   = new \mysqli_driver();
        $prevMode = $driver->report_mode;

        if ($prevMode !== MYSQLI_REPORT_OFF) {
            mysqli_report(MYSQLI_REPORT_OFF);
        }

        static::connection($alias);

        $coding     = $param['coding'] ?? null;
        $prevCoding = false;
        if (!empty($coding)) {
            $prevCoding = static::_charSet($alias);
            static::_charSet($alias, $coding);
        }

        try {
            return $method();
        } finally {

            if (!empty($prevCoding)) {
                static::_charSet($alias, $prevCoding);
            }

            if ($prevMode !== MYSQLI_REPORT_OFF) {
                mysqli_report($prevMode);
            }
        }
    }

    /**
     * Безопасный query для методов с поддержкой default:
     * при ошибке SQL возвращает false (перехватывая BaseException),
     * чтобы вызвавший метод применил $param['default'].
     */
    private static function tryQuery(string $sql, string $alias, array $param)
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
    private static function defaultResult(array $param, string $alias)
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
     * Определяет стиль плейсхолдеров шаблона и приводит запрос к
     * позиционному виду, пригодному для mysqli_prepare().
     *
     * Поддерживается один из двух стилей (смешивать нельзя):
     *   1) позиционный: '?'      — $style = STYLE_POSITION, $names пуст;
     *   2) именованный: '?FIELD' — $style = STYLE_NAMED, $names содержит
     *      имена плейсхолдеров в порядке их появления в SQL.
     *
     * Для именованного стиля возвращаемый SQL содержит '?' вместо '?FIELD',
     * а $names фиксирует, какое значение $MeanValue встанет на каждую позицию.
     *
     * @param  string $template шаблон запроса
     * @param  string $style    [out] определённый стиль плейсхолдеров
     * @param  array  $names    [out] порядок имён (для STYLE_NAMED)
     * @return string          SQL с позиционными плейсхолдерами
     *
     * @throws BaseException при смешивании позиционного и именованного стилей
     */
    private static function inject(string $template, string &$style, array &$names): string
    {
        $names    = [];
        $hasNamed = preg_match('/\?[a-zA-Z_][a-zA-Z0-9_]*/', $template) === 1;
        $hasPos   = preg_match('/\?(?![a-zA-Z_])/', $template) === 1;

        if ($hasNamed && $hasPos) {
            throw new BaseException('prepare: смешивание позиционных (?) и именованных (?NAME) плейсхолдеров не допускается');
        }

        // именованный стиль: ?name, ?age -> ? , порядок имён фиксируется в $names
        if ($hasNamed) {
            $style = PreparedStatement::STYLE_NAMED;

            return (string) preg_replace_callback(
                '/\?([a-zA-Z_][a-zA-Z0-9_]*)/',
                function ($m) use (&$names) {
                    $names[] = $m[1];
                    return '?';
                },
                $template
            );
        }

        // позиционный стиль: '?' как есть, порядок задаётся ключами $MeanValue
        $style = PreparedStatement::STYLE_POSITION;

        return $template;
    }

}
