<?php

namespace fmihel\base;

use fmihel\base\exceptions\BaseException;
use fmihel\base\exceptions\ParamNotDefined;

/** абстрактный класс с методами к реализации */
abstract class BaseCommon
{
    public const EXCEPTION = '-exception-';
    public const UNDEFINED = '-undefined-';

    // некотороые общии для всех методов значения по умолчанию
    public static $default = [
        'coding'  => 'utf8',
        'default' => self::EXCEPTION
        //'field'=>string
        //'filter'=>function
        //'default'=>any
    ];

    // персональные настройки для конкретных методов
    protected static $defaultForMethods = [
        'row'   => [],
        'value' => [],
        'rows'  => [],
        'ds'    => []
    ];


    protected static $connections = []; //

    /** сохранение данных в $connections , для подключения к базе в методе connection*/
    public static function connect(string $server, string $user, string $pass, string $baseName, string $alias, array $default = [])
    {
        if (! isset(static::$connections[$alias])) {

            static::$connections[$alias] = [
                'server'      => $server,
                'user'        => $user,
                'pass'        => $pass,
                'baseName'    => $baseName,
                'alias'       => $alias,
                'db'          => null,
                'charset'     => null,
                'transaction' => 0,
                'port'        => null,
                'socket'      => null,
                'default'     => $default,
            ];
        }
    }

    /** признак что подключились */
    public static function connected(string $alias): bool
    {
        return ! ! (static::$connections[$alias]['db'] ?? null);
    }

    /** отключаемся от базы */
    abstract public static function disconnect(string $alias);

    /** реальное подключение, этот метод будет вызываться в начале каждого пользовательского метода
     *  query,ds, value,startTransaction... проверять подключение и соотвесвенно подключать к базе
     *  если подключение неуспешно выбрасывает BaseNotConnect
     */
    abstract protected static function connection(string $alias);

    /** выполнение простого запроса к базе (без шаблонов)
     *  при
     */
    abstract public static function query(string $sql, string $alias, array $param = []);

    /** должен вернуть низкоуровневый объект DataSet для доступа к строкам результата запроса,
     * которые в последствии читаем методом read($ds) для организации перебора строк:
     * while($row = base::read($ds)){
     * ...
     * }
     * */
    abstract public static function ds(string $sql, string $alias, array $param = []);

    /** читает строку из $ds */
    abstract public static function read($ds);

    /** перемещает указатель в $ds на первую строку*/
    abstract public static function first($ds);

    /** возвращает значение первого поля из запроса, или того, которое указано в param['field']
     *  если указано param['defau']
     */
    abstract public static function value(string $sql, string $alias, array $param = []);

    /** создает транзакцию  (использует счетчик из $connections для контроля создана транзакция или нет ) */
    abstract public static function startTransaction(string $alias);

    /** подтверждает транзакцию  */
    abstract public static function commit(string $alias);

    /** откат транзакции */
    abstract public static function rollback(string $alias);

    /** возвращает первую строку запроса,
     * если результат пустой или ошибочный то возварщае $param['default]
     * если $param['default'] не задан или $param['default'] = self::EXCEPTION
     * бросает BaseException
     * */
    abstract public static function row(string $sql, string $alias, array $param = []);

    /** возвращает набор строк результата запроса
     * если результат пустой или ошибочный то возварщае $param['default], обычно []
     * если $param['default'] не задан или $param['default'] = self::EXCEPTION
     * бросает BaseException
     * $param['filter'] может содержать ф-цию, для фильтрации как значеий в строках так и самих строк
     * (должна возвращать отформатированную строку либо ничего, тогда строка не пойдет в результат)
     */
    abstract public static function rows(string $sql, string $alias, array $param = []): array;

    /** возвращает объект PreparedStatement для выполнения в execute
     * $template - шаблон-запрос, значения указываются одним из двух способов
     * (смешивать нельзя):
     *   - позиционно:     insert into users (name,age) values (?,?)
     *   - по именам:      insert into users (name,age) values (?name,?age)
     * Значения не передаются — они привязываются позднее в execute() по $MeanValue.
     * Стиль и порядок имён фиксируются здесь и используются далее в execute.
     */
    abstract public static function prepare(string $template, string $alias): PreparedStatement;

    /** выполняет подготовленный с помощью prepare запрос,
     *  привязывая значения из именованного хеш-массива $MeanValue [FieldName=>Value],
     *  определение типа i,s,d,b - автоматически.
     *  Для именованного шаблона значения берутся по именам плейсхолдеров,
     *  для позиционного — в порядке ключей $MeanValue.
     */
    abstract public static function execute($stmt, array $MeanValue);

    /** устанавливает кодировку базе
     *  если coding = null то просто возвращает текущую
     */
    abstract public static function charSet(string $alias, $coding = null): string;

    /** вычисляет значение поумолчанию любого метода, который использует $param*/
    public static function option(string $key, array $param, string $alias, string $method = '')
    {
        if (array_key_exists($key, $param)) {
            return $param[$key];
        }
        $methodDef = static::default($key, $method);
        if ($methodDef !== self::UNDEFINED) {
            return $methodDef;
        }
        if (array_key_exists($key, static::$connections[$alias]['default'])) {
            return static::$connections[$alias]['default'][$key];
        }
        if (array_key_exists($key, static::$default)) {
            return static::$default[$key];
        }
        throw new ParamNotDefined($key);
    }

    /**
     * ::default(['coding'=>'utf8']) - установка общего значения
     * ::default(['coding'=>'utf8'],'rows') - установка значения только для rows
     * ::default('coding') - возврат общего значения
     * ::default('coding','rows') - возврат общего значения
     *
     * ::default(['default'=>false]);
     * ::default(['default'=>[]],'rows')
     *
    */
    public static function default($NameOrSetParams, string $method = '')
    {
        $type = gettype($NameOrSetParams);
        if ($type === 'string') {
            $param = $NameOrSetParams;
            if (empty($method)) {
                return static::$default[$param] ?? self::UNDEFINED;
            }
            return static::$defaultForMethods[$method][$param] ?? self::UNDEFINED;
        }

        if ($type === 'array') {
            $params = $NameOrSetParams;
            if (empty($method)) {

                static::$default = array_merge(static::$default, $params);

            } else {
                if (!isset(static::$defaultForMethods[$method])) {
                    static::$defaultForMethods[$method] = [];
                }

                static::$defaultForMethods[$method] = array_merge(static::$defaultForMethods[$method], $params);
            }

        }
        throw new BaseException('param must be string or array');
    }
}
