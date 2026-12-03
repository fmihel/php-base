<?php
namespace fmihel\base;

use fmihel\base\exceptions\BaseException;
use fmihel\base\exceptions\ParamNotDefined;

/**
 * Обёртка над подготовленным запросом mysqli.
 *
 * Инкапсулирует mysqli_stmt вместе со значениями и типами bind-параметров,
 * что позволяет:
 *   - безопасно удерживать значения между prepare() и execute()
 *     (mysqli_stmt_bind_param требует ссылки на переменные, а значения
 *     хранятся как свойства объекта и не теряются);
 *   - повторно использовать один и тот же шаблон, перепривязывая новые данные.
 */
class PreparedStatement
{
    /** @var \mysqli_stmt подготовленный запрос */
    private $stmt;

    /** @var string алиас соединения */
    private $alias;

    /** @var array значения для привязки (в порядке позиционных плейсхолдеров) */
    private $values = [];

    /** @var string строка типов bind (i,s,d,b) */
    private $types = '';

    /**
     * @var array|null порядок именованных значений (ключи $MeanValue).
     * Фиксируется при первом prepare и далее используется при каждом execute,
     * поэтому повторная подстановка идёт в том же порядке, что и в шаблоне SQL.
     */
    private $order = null;

    public function __construct(\mysqli_stmt $stmt, string $alias)
    {
        $this->stmt  = $stmt;
        $this->alias = $alias;
    }

    /** Низкоуровневый mysqli_stmt */
    public function stmt(): \mysqli_stmt
    {
        return $this->stmt;
    }

    /** Алиас соединения */
    public function alias(): string
    {
        return $this->alias;
    }

    /**
     * Привязывает именованный массив $MeanValue (типы определяются автоматически).
     *
     * Порядок подстановки задаётся $order:
     *   - для именованного шаблона — порядок плейсхолдеров в SQL;
     *   - для позиционного — порядок ключей $MeanValue при первом prepare.
     * Если $order не передан и ещё не зафиксирован — берётся порядок ключей $MeanValue.
     *
     * Значения сохраняются в свойствах, поэтому ссылки, требуемые
     * mysqli_stmt_bind_param, не теряются до execute().
     */
    public function bind(array $MeanValue, array $order = null): self
    {
        if ($order !== null) {
            $this->order = $order;
        }
        if ($this->order === null) {
            $this->order = array_keys($MeanValue);
        }

        $values = [];
        foreach ($this->order as $key) {
            if (! array_key_exists($key, $MeanValue)) {
                throw new ParamNotDefined((string) $key);
            }
            $values[] = $MeanValue[$key];
        }

        $this->values = $values;
        $this->types  = self::typesOf($this->values);
        $this->bindParam();
        return $this;
    }

    /**
     * Выполняет запрос.
     * Для выборок возвращает mysqli_result, иначе true.
     * Если передан непустой именованный $MeanValue — параметры перепривязываются
     * перед выполнением (переиспользование шаблона с новыми данными) в порядке,
     * зафиксированном при первом prepare.
     * При ошибке бросает BaseException.
     */
    public function execute(array $MeanValue = [])
    {
        if (! empty($MeanValue)) {
            $this->bind($MeanValue);
        } else {
            // без новых данных — переиспользуем ранее привязанные значения
            $this->bindParam();
        }

        return self::invoke(function () {
            if (@mysqli_stmt_execute($this->stmt) === false) {
                throw new BaseException(mysqli_stmt_error($this->stmt), $this->alias);
            }

            $result = @mysqli_stmt_get_result($this->stmt);

            return $result instanceof \mysqli_result ? $result : true;
        });
    }

    /** Закрывает подготовленный запрос */
    public function close(): void
    {
        self::invoke(function () {
            @mysqli_stmt_close($this->stmt);
        });
    }

    /**
     * Функциональная обёртка для выполнения логики, зависящей от mysqli.
     *
     * На время выполнения $method временно отключает автоматический выброс
     * исключений mysqli (mysqli_report) и восстанавливает прежний режим
     * (report_mode) после завершения. Возвращает результат $method.
     *
     * @param  callable $method
     * @return mixed
     */
    private static function invoke($method)
    {
        $driver       = new \mysqli_driver();
        $previousMode = $driver->report_mode;

        mysqli_report(MYSQLI_REPORT_OFF);
        try {
            return $method();
        } finally {
            mysqli_report($previousMode);
        }
    }

    /**
     * Привязка значений через ссылки (требование mysqli_stmt_bind_param).
     * Ссылки указывают на элементы $this->values, т.е. живут столько же,
     * сколько и сам объект.
     */
    private function bindParam(): void
    {
        if (empty($this->values)) {
            return;
        }

        $refs = [];
        foreach ($this->values as $i => $value) {
            $refs[$i] = &$this->values[$i];
        }

        self::invoke(function () use ($refs) {
            @mysqli_stmt_bind_param($this->stmt, $this->types, ...$refs);
        });
    }

    /** Автоматическое определение типов bind-параметров */
    private static function typesOf(array $values): string
    {
        $types = '';
        foreach ($values as $v) {
            if (is_bool($v) || is_int($v)) {
                $types .= 'i';
            } elseif (is_float($v)) {
                $types .= 'd';
            } else {
                // string, null, blob и прочее
                $types .= 's';
            }
        }
        return $types;
    }
}
