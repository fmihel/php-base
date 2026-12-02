<?php
namespace fmihel\base;

use fmihel\base\exceptions\MethodIsNotDefined;

/** абстрактный класс с методами к реализации */
class BaseCommon
{
    const EXCEPTION = '-exception-';

    // некотороые общии для всех методов значения поумолчанию
    public static $default = [
        'coding' => 'utf8',
    ];
    protected static $db = []; // 

    /** сохранение данных в $db , для подключения к базе в методе connection*/
    public static function connect(string $server, string $user, string $pass, string $baseName, string $alias, array $default = []): bool
    {
        if (! isset(self::$db[$alias])) {

            self::$db[$alias] = [
                'server'      => $server,
                'user'        => $user,
                'pass'        => $pass,
                'baseName'    => $baseName,
                'alias'       => $alias,
                'connected'   => false,
                'db'          => null,
                'charset'     => null,
                'transaction' => 0,
                'default'     => array_merge([
                    'default' => self::EXCEPTION,
                    'coding'  => 'utf8',
                ], $default),
            ];
        }

        return isset(self::$db[$alias]);
    }

    /** признак что подключились */
    public static function connected(string $alias): bool
    {
        return self::$db[$alias]['connected'] ?? false;
    }

    /** отключаемся от базы */
    public static function disconnect(string $alias)
    {
        // if (self::connected($alias)) {
        //     $db['alias']['connected'] = false;
        // }
        throw new MethodIsNotDefined(__METHOD__);
    }

    /** реальное подключение, этот метод будет вызываться в начале каждого пользовательского метода
     *  query,ds, value,startTransaction... проверять подключение и соотвесвенно подключать к базе
     *  если подключение неуспешно выбрасывает BaseNotConnect
     */
    protected static function connection(string $alias)
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    /** выполнение простого запроса к базе */
    public static function query(string $sql, string $alias, array $param = [])
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    /** должен вернуть низкоуровневый объект DataSet для доступа к строкам результата запроса,
     * которые в последствии читаем методом read($ds) для организации перебора строк:
     * while($row = base::read($ds)){
     * ...
     * }
     * */
    public static function ds(string $sql, string $alias, array $param = [])
    {
        throw new MethodIsNotDefined(__METHOD__);
    }
    /** читает строку из $ds */
    public static function read($ds)
    {
        throw new MethodIsNotDefined(__METHOD__);
    }
    /** перемещает указатель в $ds на первую строку*/
    public static function first($ds)
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    /** возвращает щначение первого поля из запроса, или того, которое указано в param['field']
     *  если указано param[']
     */
    public static function value(string $sql, string $alias, array $param = [])
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    /** создает транзакцию  (использует счетчик из $db для контроля создана транзакция или нет ) */
    public static function startTransaction(string $alias)
    {
        throw new MethodIsNotDefined(__METHOD__);
    }
    /** подтверждает транзакцию  */
    public static function commit(string $alias)
    {
        throw new MethodIsNotDefined(__METHOD__);
    }
    /** откат транзакции */
    public static function rollback(string $alias)
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    /** возвращает первую строку запроса,
     * если результат пустой или ошибочный то возварщае $param['default]
     * если $param['default'] не задан или $param['default'] = self::EXCEPTION
     * бросает BaseException
     * */
    public static function row(string $sql, string $alias, $param = [])
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    /** возвращает набор строк результата запроса
     * если результат пустой или ошибочный то возварщае $param['default], обычно []
     * если $param['default'] не задан или $param['default'] = self::EXCEPTION
     * бросает BaseException
     * $param['filter'] может содержать ф-цию, для фильтрации как значеий в строках так и самих строк
     * (должна возвращать отформатированную строку либо ничего, тогда строка не пойдет в результат)
     */
    public static function rows(string $sql, string $alias, $param = []): array
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    /** возвращает  объект для выполнения в execute
     * $templateOrStmt - шаблон-запрос или уже ранее подготовленный объект $stmt
     * шаблон может быть как с использованием последовательной вставке , типа
     * insert into users (name,age) values (?,?)
     * Или с использованием именованых переменных
     * insert into users (name,age) values (?name,?age)
     *
     * MeanValue - [ FieldName1=>Value1 , ... ] хеш массив Поле-Значение, по которому будет встроены
     * параметры, определение типа i,s,b,.. автоматически
     */
    public static function prepare($templateOrStmt, array $MeanValue, array $params = [])
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    /** выполняет подготовленный с помощью prepare запрос */
    public static function execute($stmt)
    {
        throw new MethodIsNotDefined(__METHOD__);
    }

    /** устанавливает кодировку базе
     *  если coding = null то просто возвращает текущую
     */
    public static function charSet(string $alias, $coding = null)
    {

    }

}
