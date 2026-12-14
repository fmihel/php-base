<?php

namespace fmihel\base\test\Table;

use fmihel\base\Base;
use fmihel\base\Table;
use fmihel\base\exceptions\BaseException;
use fmihel\base\exceptions\BaseNotConnect;
use fmihel\base\test\BaseTestCase;

use function fmihel\base\utils\EXPRESSION;

/**
 * Тесты метода Table::update().
 *
 * update() обновляет данные таблицы:
 *   - обязателен $param['where'] (иначе BaseException);
 *   - из $param['data'] берутся только реально существующие поля таблицы;
 *   - первичный ключ автоматически исключается из обновляемых полей;
 *   - $param['include'] / $param['exclude'] управляют набором полей;
 *   - $param['execute'] = false позволяет построить запрос без выполнения;
 *   - $param['log'] = true выводит получившийся SQL в лог.
 *
 * Тесты, меняющие данные, выполняются внутри транзакции и откатываются.
 */
class UpdateTest extends BaseTestCase
{
    /** Перехватывает вывод console::log() (через error_log) в строку */
    private function captureLog(callable $fn): string
    {
        $file = tempnam(sys_get_temp_dir(), 'phpbase_log_');
        $prev = ini_get('error_log');
        ini_set('error_log', $file);

        try {
            $fn();
        } finally {
            ini_set('error_log', $prev);
        }

        $log = (string) file_get_contents($file);
        @unlink($file);

        return $log;
    }

    /** Обновляет существующую строку по литеральному условию WHERE */
    public function testUpdateChangesExistingRow(): void
    {
        Base::startTransaction($this->alias());

        try {
            Table::update([
                'table' => 'users',
                'data'  => ['NAME' => 'mike-new'],
                'where' => '`ID_USER` = 1',
                'alias' => $this->alias(),
            ]);

            $row = Base::row('select `NAME` from `users` where `ID_USER` = 1', $this->alias());
            $this->assertSame('mike-new', $row['NAME']);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** Обновление с именованным плейсхолдером в WHERE */
    public function testUpdateWithNamedWhere(): void
    {
        Base::startTransaction($this->alias());

        try {
            Table::update([
                'table' => 'users',
                'data'  => ['NAME' => 'soma-new', 'ID_USER' => 2],
                'where' => '`ID_USER` = ?ID_USER',
                'alias' => $this->alias(),
            ]);

            $row = Base::row('select `NAME` from `users` where `ID_USER` = 2', $this->alias());
            $this->assertSame('soma-new', $row['NAME']);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** Пустое условие WHERE бросает BaseException */
    public function testUpdateWhereNotDefinedThrowsBaseException(): void
    {
        $this->expectException(BaseException::class);

        Table::update([
            'table' => 'users',
            'data'  => ['NAME' => 'x'],
            'alias' => $this->alias(),
        ]);
    }

    /** execute = false не выполняет запрос и не меняет данные */
    public function testUpdateExecuteFalseDoesNotChange(): void
    {
        Base::startTransaction($this->alias());

        try {
            Table::update([
                'table'   => 'users',
                'data'    => ['NAME' => 'should-not-apply'],
                'where'   => '`ID_USER` = 1',
                'alias'   => $this->alias(),
                'execute' => false,
            ]);

            $row = Base::row('select `NAME` from `users` where `ID_USER` = 1', $this->alias());
            $this->assertSame('mike', $row['NAME']);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** Первичный ключ исключается из обновляемых полей */
    public function testUpdateExcludesPrimaryKeyFromSet(): void
    {
        Base::startTransaction($this->alias());

        try {
            Table::update([
                'table' => 'users',
                'data'  => ['NAME' => 'renamed', 'ID_USER' => 99],
                'where' => '`ID_USER` = 1',
                'alias' => $this->alias(),
            ]);

            $row = Base::row('select `NAME` from `users` where `ID_USER` = 1', $this->alias());
            $this->assertSame('renamed', $row['NAME']);

            // строка с новым значением первичного ключа не должна появиться
            $count = Base::value('select count(*) from `users` where `ID_USER` = 99', $this->alias());
            $this->assertEquals(0, $count);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** include ограничивает список обновляемых полей */
    public function testUpdateIncludeOnly(): void
    {
        Base::startTransaction($this->alias());

        try {
            Table::update([
                'table'   => 'users',
                'data'    => ['NAME' => 'inc-name', 'AGE' => 100],
                'where'   => '`ID_USER` = 1',
                'alias'   => $this->alias(),
                'include' => ['NAME'],
            ]);

            $row = Base::row('select `NAME`,`AGE` from `users` where `ID_USER` = 1', $this->alias());
            $this->assertSame('inc-name', $row['NAME']);
            $this->assertEquals(23, $row['AGE']); // AGE не обновлялся
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** exclude исключает указанные поля из обновления */
    public function testUpdateExclude(): void
    {
        Base::startTransaction($this->alias());

        try {
            Table::update([
                'table'   => 'users',
                'data'    => ['NAME' => 'exc-name', 'AGE' => 100],
                'where'   => '`ID_USER` = 1',
                'alias'   => $this->alias(),
                'exclude' => ['AGE'],
            ]);

            $row = Base::row('select `NAME`,`AGE` from `users` where `ID_USER` = 1', $this->alias());
            $this->assertSame('exc-name', $row['NAME']);
            $this->assertEquals(23, $row['AGE']); // AGE исключён
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** Несуществующие в таблице поля игнорируются (Validate::keys) */
    public function testUpdateUnknownFieldsIgnored(): void
    {
        Base::startTransaction($this->alias());

        try {
            Table::update([
                'table' => 'users',
                'data'  => ['NAME' => 'known', 'NO_SUCH_FIELD' => 123],
                'where' => '`ID_USER` = 1',
                'alias' => $this->alias(),
            ]);

            $row = Base::row('select `NAME` from `users` where `ID_USER` = 1', $this->alias());
            $this->assertSame('known', $row['NAME']);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** log = true выводит получившийся SQL-запрос */
    public function testUpdateLogWritesQuery(): void
    {
        Base::startTransaction($this->alias());

        try {
            $log = $this->captureLog(function () {
                Table::update([
                    'table' => 'users',
                    'data'  => ['NAME' => 'logged'],
                    'where' => '`ID_USER` = 1',
                    'alias' => $this->alias(),
                    'log'   => true,
                ]);
            });
        } finally {
            Base::rollback($this->alias());
        }

        $this->assertStringContainsString('update `users` set', $log);
        $this->assertStringContainsString('`NAME`=?NAME', $log);
    }

    /** Неизвестный алиас соединения бросает BaseNotConnect */
    public function testUpdateNotConnectedAliasThrowsBaseNotConnect(): void
    {
        $this->expectException(BaseNotConnect::class);

        Table::update([
            'table' => 'users',
            'data'  => ['NAME' => 'x'],
            'where' => '`ID_USER` = 1',
            'alias' => 'alias-not-connected-' . uniqid(),
        ]);
    }

    /** Функциональное значение (EXPRESSION) применяется в SET как есть */
    public function testUpdateExpressionValue(): void
    {
        Base::startTransaction($this->alias());

        try {
            Table::update([
                'table' => 'users',
                'data'  => ['AGE' => EXPRESSION('`AGE` + 5')],
                'where' => '`ID_USER` = 1',
                'alias' => $this->alias(),
            ]);

            $row = Base::row('select `AGE` from `users` where `ID_USER` = 1', $this->alias());
            $this->assertEquals(28, $row['AGE']); // 23 + 5
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** EXPRESSION-поле попадает в SQL выражением, без плейсхолдера */
    public function testUpdateExpressionNotParameterizedInLog(): void
    {
        Base::startTransaction($this->alias());

        try {
            $log = $this->captureLog(function () {
                Table::update([
                    'table'   => 'users',
                    'data'    => ['NAME' => 'zzz', 'AGE' => EXPRESSION('`AGE` + 1')],
                    'where'   => '`ID_USER` = 1',
                    'alias'   => $this->alias(),
                    'log'     => true,
                    'execute' => false,
                ]);
            });
        } finally {
            Base::rollback($this->alias());
        }

        $this->assertStringContainsString('`AGE`=`AGE` + 1', $log);
        $this->assertStringNotContainsString('?AGE', $log);
        $this->assertStringContainsString('`NAME`=?NAME', $log);
    }
}
