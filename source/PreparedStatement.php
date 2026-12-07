<?php

namespace fmihel\base;

use fmihel\base\exceptions\BaseException;
use fmihel\base\exceptions\ParamNotDefined;

/**
 * Обёртка над подготовленным запросом mysqli.
 *
 * Объект создаётся методом Base::prepare() и хранит:
 *   - сам mysqli_stmt (запрос уже подготовлен);
 *   - стиль плейсхолдеров (позиционный '?' или именованный '?FIELDNAME');
 *   - порядок имён для именованного стиля (фиксируется по шаблону).
 *
 * Значения же привязываются позже — в момент Base::execute(), по переданному
 * $MeanValue. Это позволяет использовать один подготовленный запрос много раз
 * с разными наборами данных (см. PreparedStatement::bind()/execute()).
 */
class PreparedStatement
{
    /** позиционный стиль: значения берутся в порядке ключей $MeanValue */
    public const STYLE_POSITION = 'position';

    /** именованный стиль: значения берутся по именам плейсхолдеров ?FIELDNAME */
    public const STYLE_NAMED = 'named';

    /** @var \mysqli_stmt подготовленный запрос */
    private $stmt;

    /** @var string алиас соединения */
    private $alias;

    /** @var string стиль плейсхолдеров шаблона */
    private $style;

    /** @var array порядок имён плейсхолдеров (только для STYLE_NAMED) */
    private $names = [];

    /** @var array значения для привязки (в порядке позиционных плейсхолдеров) */
    private $values = [];

    /** @var string строка типов bind (i,s,d,b) */
    private $types = '';

    /**
     * @param \mysqli_stmt $stmt  уже подготовленный запрос
     * @param string       $alias алиас соединения
     * @param string       $style стиль плейсхолдеров (STYLE_POSITION|STYLE_NAMED)
     * @param array        $names порядок имён плейсхолдеров для STYLE_NAMED
     */
    public function __construct(\mysqli_stmt $stmt, string $alias, string $style = self::STYLE_POSITION, array $names = [])
    {
        $this->stmt  = $stmt;
        $this->alias = $alias;
        $this->style = $style;
        $this->names = $names;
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

    /** Стиль плейсхолдеров шаблона */
    public function style(): string
    {
        return $this->style;
    }

    /** Порядок имён плейсхолдеров (для именованного стиля) */
    public function names(): array
    {
        return $this->names;
    }

    /**
     * Привязывает именованный массив $MeanValue к позиционным плейсхолдерам.
     *
     *   - для именованного шаблона значения берутся по именам плейсхолдеров
     *     в порядке их появления в SQL (порядок зафиксирован при prepare);
     *   - для позиционного — значения берутся в порядке ключей $MeanValue.
     *
     * Тип (i,s,d,b) определяется автоматически. Значения сохраняются в
     * свойствах объекта, поэтому ссылки, требуемые mysqli_stmt_bind_param,
     * не теряются до execute().
     */
    public function bind(array $MeanValue): self
    {
        $values = [];

        if ($this->style === self::STYLE_NAMED) {
            foreach ($this->names as $name) {
                if (! array_key_exists($name, $MeanValue)) {
                    throw new ParamNotDefined((string) $name);
                }
                $values[] = $MeanValue[$name];
            }
        } else {
            foreach ($MeanValue as $value) {
                $values[] = $value;
            }
        }

        $this->values = $values;
        $this->types  = self::typesOf($this->values);
        $this->bindParam();
        return $this;
    }

    /**
     * Привязывает $MeanValue и выполняет запрос.
     * Для выборок возвращает mysqli_result, иначе true.
     * При ошибке бросает BaseException.
     */
    public function execute(array $MeanValue)
    {
        $this->bind($MeanValue);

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
