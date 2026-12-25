<?php

namespace fmihel\base;

use fmihel\base\exceptions\BaseException;
use fmihel\base\exceptions\ConnectError;
use fmihel\base\exceptions\ParamNotDefined;
use fmihel\base\exceptions\TransactionError;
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
class Base
{
    public const EXCEPTION = '-exception-';
    public const UNDEFINED = '-undefined-';

    // некотороые общии для всех методов значения по умолчанию
    public static $default = [
        'coding'  => 'utf8mb4',
        'default' => false, // только для ::value()
    ];

    private static $driver      = null; // mysqli driver (грузить из ::driver)
    private static $connections = []; //


    /** сохранение данных в $connections , для подключения к базе в методе connection (ленивое подключение)*/
    // public static function connect(string $server, string $user, string $pass, string $baseName, string $alias, array $default = [])
    public static function connect(array $config)
    {
        $alias = $config['alias'] ?? '';

        if (! isset(self::$connections[$alias])) {

            $acoding = (isset($config['coding']) && !empty($config['coding'])) ? ['coding' => $config['coding']] : [];

            self::$connections[$alias] = [
                'server'      => $config['server'] ?? '',
                'user'        => $config['user'] ?? '',
                'pass'        => $config['pass'] ?? '',
                'baseName'    => $config['baseName'] ?? '',
                'alias'       => $alias,
                'db'          => null,
                'coding'      => null,
                'transaction' => 0,
                'port'        => $config['port'] ?? null,
                'socket'      => $config['socket'] ?? null,
                'default'     => array_merge(
                    $acoding,
                    $config['default'] ?? []
                ),
            ];
        }
    }

    /** Закрывает соединение по алиасу и сбрасывает состояние */
    public static function disconnect(string $alias)
    {
        try {
            if (self::is_connected($alias)) {
                mysqli_close(self::$connections[$alias]['db']);
            }
            if (isset(self::$connections[$alias])) {
                self::$connections[$alias]['db']          = null;
                self::$connections[$alias]['transaction'] = 0;
                self::$connections[$alias]['coding']      = null;
            }
            Cache::free();
            self::$driver = null;

        } catch (\Throwable $th) {
            throw new BaseException($th->getMessage(), $th->getCode(), $th);
        };


        // сбрасываем кэш
    }

    /** признак что подключились */
    public static function is_connected(string $alias): bool
    {
        return ! ! (self::$connections[$alias]['db'] ?? null);
    }

    /**
     * Вычисляет значение по умолчанию любого метода, который использует $param
     * @param {string} = имя переменнной
     * @param {array} - приоритетный список, который может содежать нужный параметр
     * @param {string} - алиас базы
     */
    public static function option(string $key, array $param, string $alias)
    {
        // поиска в переданных параметрах
        if (array_key_exists($key, $param)) {
            return $param[$key];
        }

        if (!isset(self::$connections[$alias])) {
            throw new BaseException("alias `$alias` not define");
        };

        // поиск в значениях по умолчанию
        if (array_key_exists($key, self::$connections[$alias]['default'])) {
            return self::$connections[$alias]['default'][$key];
        }
        // поиск в общих значениях по умолчанию
        if (array_key_exists($key, self::$default)) {
            return self::$default[$key];
        }
        throw new ParamNotDefined($key);
    }

    // =========================================================================
    // Подключение / отключение
    // =========================================================================

    /**
     * Реальное подключение к базе по алиасу.
     * Если соединение уже установлено — выходит сразу.
     * При неудаче бросает ConnectError.
     */
    private static function connection(string $alias)
    {
        if (! isset(self::$connections[$alias])) {
            throw new ConnectError("$alias not defined");
        }

        if (self::is_connected($alias)) {
            return;
        }

        try {
            $conn = &self::$connections[$alias];

            $db = mysqli_init();
            $db->real_connect(
                $conn['server'],
                $conn['user'],
                $conn['pass'],
                $conn['baseName'],
                $conn['port'],
                $conn['socket']
            );

            if ($db->connect_errno) {
                throw new ConnectError($db->connect_error, $db->connect_errno);
            }

            $conn['db'] = $db;

            // получим текущую физическую кодировку соединения
            $currentCharset = mysqli_character_set_name($db);
            // то что хотим в итоге установить
            $needCharset = self::option('coding', [], $alias);

            if (empty($needCharset)) {
                throw new ParamNotDefined('coding');
            }

            // уставновим физически то, что необходимо
            if ($currentCharset !== $needCharset) {
                self::_charSet($alias, $needCharset);
            } else {
                // выставим в параметре реальное значение
                $conn['coding'] = $needCharset;
            }

        } catch (\mysqli_sql_exception $e) {
            throw new ConnectError("connect to $alias: ".mysqli_connect_error(), mysqli_connect_errno(), $e);
        } catch (\Throwable $th) {
            throw new ConnectError("error in ::connection($alias)", $th->getCode(), $th);
        }


    }

    /**
     * Устанавливает кодировку соединения Если $coding !== null
     * Возвращает текущую кодировку.
     */
    public static function charSet(string $alias, $coding = null): string
    {
        return (string) self::invoke(function () use ($alias, $coding) {
            return self::_charSet($alias, $coding);
        }, $alias);

    }

    private static function _charSet(string $alias, $coding = null): string
    {
        $conn = &self::$connections[$alias];
        if (empty($coding)) {
            return $conn['coding'];
        }

        if ($conn['coding'] !== $coding) {
            mysqli_set_charset($conn['db'], $coding);
            $conn['coding'] = $coding;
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
        return self::invoke(function () use ($sql, $alias, $param) {
            $db     = self::$connections[$alias]['db'];
            $result = mysqli_query($db, $sql);
            return $result;

        }, $alias, $param);
    }

    /**
     * Возвращает низкоуровневый DataSet (mysqli_result) для перебора строк:
     *   $ds = Base::ds($sql, $alias);
     *   while ($row = Base::read($ds)) { ... }
     */
    public static function ds(string $sql, string $alias, array $param = [])
    {
        return self::query($sql, $alias, $param);
    }

    /** Читает очередную строку из $ds (ассоциативный массив) или null в конце */
    public static function read($ds)
    {
        try {

            if ($ds instanceof \mysqli_result) {
                $row = mysqli_fetch_assoc($ds);
                return $row === false ? null : $row;
            }

        } catch (\Throwable $th) {
            throw new BaseException($th->getMessage(), $th->getCode(), $th);
        }
        return null;
    }

    public static function free($ds)
    {
        try {

            if ($ds instanceof \mysqli_result) {
                mysqli_free_result($ds);
            }

        } catch (\Throwable $th) {
            throw new BaseException($th->getMessage(), $th->getCode(), $th);
        }
    }

    /** Перемещает указатель $ds на первую строку, возвращает $ds */
    public static function first($ds)
    {
        try {
            if ($ds instanceof \mysqli_result) {
                if (mysqli_num_rows($ds) > 0) {
                    mysqli_data_seek($ds, 0);
                }
            }
        } catch (\Throwable $th) {
            throw new BaseException($th->getMessage(), $th->getCode(), $th);
        }

        return $ds;

    }



    // =========================================================================
    // Высокоуровневые выборки (с поддержкой default / filter)
    // =========================================================================

    /**
     * Возвращает значение первого поля из запроса (или поля $param['field']).
     * Если результат пустой — возвращает $param['default'],
     */
    public static function value(string $sql, string $alias, array $param = [])
    {

        $result = self::query($sql, $alias, $param);

        $default = self::option('default', $param, $alias);

        if (! ($result instanceof \mysqli_result)) {
            return $default;
        }

        try {

            $row = self::read($result);

            if (! is_array($row) || count($row) === 0) {
                return $default;
            }

            $field = $param['field'] ?? array_key_first($row);

            return array_key_exists($field, $row) ? $row[$field] : $default;

        } catch (BaseException $e) {
            throw $e;
        } catch (\Throwable $th) {
            throw new BaseException($th->getMessage(), $th->getCode(), $th);
        } finally {
            self::free($result);
        }

    }

    /**
     * Возвращает первую строку запроса.
     * Если результат пустой — возвращает [],
     * В противном случае BaseException
     */
    public static function row(string $sql, string $alias, array $param = []): array
    {
        $result = self::query($sql, $alias, $param);

        if (! ($result instanceof \mysqli_result)) {
            return [];
        }
        try {
            $row = self::read($result);
        } finally {
            self::free($result);
        }

        return empty($row) ? [] : $row;
    }

    /**
     * Возвращает набор строк результата запроса.
     *
     * Если результат пустой — возвращает [],
     * В противном случае Exception
     *
     * $param['filter'] может содержать функцию для форматирования каждой строки.
     * Функция принимает строку (асс. массив значений) и должна вернуть
     * изменённую строку, либо null — тогда строка не попадёт в результат.
     * Если filter сгенерит Exception то он без изменений пойдет наверх
     */
    public static function rows(string $sql, string $alias, array $param = []): array
    {

        $result = self::query($sql, $alias, $param);

        if (! ($result instanceof \mysqli_result)) {
            return [];
        }

        $out = [];

        try {
            $filter = $param['filter'] ?? null;
            if (!is_callable($filter)) {
                $filter = null;
            };

            $i = 0;
            while (($row = self::read($result)) !== null) {
                if ($filter) {
                    $row = $filter($row, $i);
                }
                if ($row !== null) {
                    $out[] = $row;
                }
                $i++;
            }

        } finally {
            self::free($result);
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
        self::invoke(function () use ($alias) {
            try {
                $conn = &self::$connections[$alias];

                if ($conn['transaction'] == 0) {
                    mysqli_begin_transaction($conn['db']);
                }
                $conn['transaction']++;

            } catch (\Throwable $th) {
                throw new TransactionError("startTransaction[$alias]: ".$th->getMessage());
            }

        }, $alias);

    }

    /** Подтверждает транзакцию (COMMIT выполняется при обнулении счётчика) */
    public static function commit(string $alias)
    {
        self::invoke(function () use ($alias) {
            try {
                $conn = &self::$connections[$alias];

                if ($conn['transaction'] > 0) {
                    $conn['transaction']--;
                    if ($conn['transaction'] == 0) {
                        mysqli_commit($conn['db']);
                    }
                } else {
                    throw new TransactionError("overlow call");
                }
            } catch (\Throwable $th) {
                throw new TransactionError("commit[$alias]: ".$th->getMessage(), $th->getCode(), $th);
            }
        }, $alias);

    }

    /** Стековая ф-ция откатывает транзакцию при обнулении счётчика */
    public static function rollback(string $alias)
    {
        self::invoke(function () use ($alias) {
            try {

                $conn = &self::$connections[$alias];

                if ($conn['transaction'] > 0) {
                    $conn['transaction']--;
                    if ($conn['transaction'] === 0) {
                        mysqli_rollback($conn['db']);
                    }
                } else {
                    throw new TransactionError("overlow call");
                }
            } catch (\Throwable $th) {
                throw new TransactionError("rollback[$alias]: ".$th->getMessage());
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
     * execute() по $FieldValues. Стиль и порядок имён фиксируются здесь, при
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

        $sql = self::inject($template, $style, $names);

        $stmt = self::invoke(function () use ($sql, $alias) {
            $db = self::$connections[$alias]['db'];
            return mysqli_prepare($db, $sql);
        }, $alias);

        return new PreparedStatement($stmt, $alias, $style, $names);
    }

    /**
     * Выполняет подготовленный запрос (обёртку PreparedStatement),
     * привязывая к нему данные из $FieldValues.
     *
     * Для именованного шаблона значения берутся по именам плейсхолдеров,
     * для позиционного — в порядке ключей $FieldValues.
     * Для выборок возвращает mysqli_result, иначе true.
     * При ошибке бросает BaseException.
     */
    public static function execute($stmt, array $FieldValues)
    {
        if (! ($stmt instanceof PreparedStatement)) {
            throw new BaseException('execute: stmt is not valid');
        }

        return $stmt->execute($FieldValues);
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
        $full = Cache::cache([__METHOD__,$alias,$table], function () use ($table, $alias) {
            return self::rows(
                'SHOW COLUMNS FROM `' . $table . '`',
                $alias,
                [
                    'filter' => function ($row) {
                        return array_merge($row, ['prepare' => fieldTypeAsPrepare($row['Type'])]);
                    }]
            );
        }, $refresh);


        switch ($infoType) {
            case 'full':
                // полные строки SHOW COLUMNS (Field, Type, Null, Key, Default, Extra)
                return $full;
            case 'types':
                // хеш [ИмяПоля => Тип]
                $out = [];
                foreach ($full as $column) {
                    $out[$column['Field']] = $column['Type'];
                }
                return $out;
            case 'prepare':
                // хеш [ИмяПоля => Тип]
                $out = [];
                foreach ($full as $column) {
                    $out[$column['Field']] = $column['prepare'];
                }
                return $out;
            case 'short':
            default:
                // просто список имён полей
                return array_column($full, 'Field');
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

        self::push_report_mode(MYSQLI_REPORT_ERROR | MYSQLI_REPORT_STRICT);


        try {
            self::connection($alias);

            $coding     = $param['coding'] ?? null;
            $prevCoding = false;
            if (!empty($coding)) {
                $prevCoding = self::_charSet($alias);
                self::_charSet($alias, $coding);
            }

            try {
                return $method();
            } catch (BaseException $e) {
                throw $e;
            } catch (\Throwable $th) {
                throw new BaseException($th->getMessage(), $th->getCode(), $th);
            } finally {

                if (!empty($prevCoding)) {
                    self::_charSet($alias, $prevCoding);
                }
            }

        } finally {
            self::pop_report_mode();
        }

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
     * а $names фиксирует, какое значение $FieldValues встанет на каждую позицию.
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

        // позиционный стиль: '?' как есть, порядок задаётся ключами $FieldValues
        $style = PreparedStatement::STYLE_POSITION;

        return $template;
    }

    private static function driver()
    {
        if (is_null(self::$driver)) {
            self::$driver = new \mysqli_driver();
        }
        return self::$driver;


    }
    private static $prev_report_mode = [];
    /**
     *  устанавливает новый режим работы с ошибками
     *  ф-ция стековая, для восстановления использовать
     *  pop_report_mode
     */
    private static function push_report_mode(int $NEW_MODE)
    {
        $driver = self::driver();

        $current                  = $driver->report_mode;
        self::$prev_report_mode[] = $current;

        if ($current !== $NEW_MODE) {
            mysqli_report($NEW_MODE);
        }

    }

    private static function pop_report_mode()
    {
        if (count(self::$prev_report_mode) === 0) {
            throw new \Exception('overload method call');
        }

        $driver = self::driver();

        $restory = array_pop(self::$prev_report_mode);
        $current = $driver->report_mode;

        if ($restory !== $current) {
            mysqli_report($restory);
        }
    }



}
