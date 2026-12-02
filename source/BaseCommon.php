<?php
namespace fmihel\base;

use fmihel\base\exceptions\ParamNotDefined;

/** абстрактный класс с методами к реализации */
abstract class BaseCommon
{
    const EXCEPTION = '-exception-';

    // некотороые общии для всех методов значения по умолчанию
    public static $default = [
        'coding' => 'utf8',
        //'field'=>string
        //'filter'=>function
        //'default'=>any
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
                'default'     => array_merge([
                    'default' => self::EXCEPTION,
                    'coding'  => 'utf8',
                ], $default),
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

    /** возвращает  объект для выполнения в execute
     * $templateOrStmt - шаблон-запрос или уже ранее подготовленный объект $stmt
     * шаблон может быть как с использованием последовательной вставке , типа
     * insert into users (name,age) values (?,?)
     * Или с использованием именованых переменных
     * insert into users (name,age) values (?name,?age)
     *
     * MeanValue - [ FieldName1=>Value1 , ... ] именованный хеш массив Поле-Значение,
     * по которому будут встроены параметры, определение типа i,s,b,.. автоматически.
     * Порядок подстановки фиксируется при первом prepare и используется далее в execute.
     */
    abstract public static function prepare($templateOrStmt, array $MeanValue, string $alias, array $param = []);

    /** выполняет подготовленный с помощью prepare запрос
     *  $MeanValue - именованный массив новых значений для перепривязки (необязательно),
     *  порядок подстановки берётся из первого вызова prepare
     */
    abstract public static function execute($stmt, array $MeanValue = []);

    /** устанавливает кодировку базе
     *  если coding = null то просто возвращает текущую
     */
    abstract public static function charSet(string $alias, $coding = null): string;

    /** вычисляет значение поумолчанию любого метода, который использует $param*/
    public static function option(string $key, array $param, string $alias)
    {
        if (array_key_exists($key, $param)) {
            return $param[$key];
        }
        if (array_key_exists($key, static::$connections[$alias]['default'])) {
            return static::$connections[$alias]['default'][$key];
        }
        if (array_key_exists($key, static::$default[$key])) {
            return static::$default[$key];
        }
        throw new ParamNotDefined($key);
    }
}
