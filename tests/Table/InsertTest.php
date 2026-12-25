<?php

namespace fmihel\base\test\Table;

use fmihel\base\Base;
use fmihel\base\Table;
use fmihel\base\exceptions\ConnectError;
use fmihel\base\test\BaseTestCase;
use fmihel\console;

use function fmihel\base\utils\EXPRESSION;

/**
 * Тесты метода Table::insert().
 *
 * insert() добавляет новую запись:
 *   - из $param['data'] берутся только реально существующие поля таблицы;
 *   - первичный ключ автоматически исключается (назначается автоинкрементом);
 *   - $param['include'] / $param['exclude'] управляют набором полей;
 *   - возвращает id вставленной записи, либо -1 если вставка не выполнена;
 *   - $param['execute'] = false позволяет не выполнять запрос;
 *   - $param['log'] = true выводит получившийся SQL в лог.
 *
 * Тесты, меняющие данные, выполняются внутри транзакции и откатываются.
 */
class InsertTest extends BaseTestCase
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

    /** insert() возвращает id новой записи */
    public function testInsertReturnsNewId(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insert([
                'table' => 'users',
                'data'  => ['NAME' => 'inserted', 'AGE' => 33],
                'alias' => $this->alias(),
            ]);

            $this->assertGreaterThan(0, $id);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** insert() записывает переданные данные */
    public function testInsertWritesData(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insert([
                'table' => 'users',
                'data'  => ['NAME' => 'nova', 'AGE' => 44],
                'alias' => $this->alias(),
            ]);

            $row = Base::row('select `NAME`,`AGE` from `users` where `ID_USER` = ' . $id, $this->alias());
            $this->assertSame('nova', $row['NAME']);
            $this->assertEquals(44, $row['AGE']);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** insert() возвращает id, совпадающий с LAST_INSERT_ID() */
    public function testInsertReturnsLastInsertId(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insert([
                'table' => 'users',
                'data'  => ['NAME' => 'last-id'],
                'alias' => $this->alias(),
            ]);
            $last = Base::value('select LAST_INSERT_ID()', $this->alias());

            $this->assertEquals($last, $id);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** execute = false возвращает -1 и не вставляет запись */
    public function testInsertExecuteFalseReturnsMinusOne(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insert([
                'table'   => 'users',
                'data'    => ['NAME' => 'no-insert'],
                'alias'   => $this->alias(),
                'execute' => false,
            ]);

            $this->assertSame(-1, $id);

            $count = Base::value('select count(*) from `users` where `NAME` = "no-insert"', $this->alias());
            $this->assertEquals(0, $count);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** Первичный ключ исключается из вставляемых данных (назначается автоинкремент) */
    public function testInsertExcludesPrimaryKey(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insert([
                'table' => 'users',
                'data'  => ['ID_USER' => 999, 'NAME' => 'pk-test'],
                'alias' => $this->alias(),
            ]);

            $this->assertNotSame(999, $id);
            $this->assertGreaterThan(0, $id);

            $count = Base::value('select count(*) from `users` where `ID_USER` = 999', $this->alias());
            $this->assertEquals(0, $count);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** include ограничивает список вставляемых полей (остальные — по умолчанию) */
    public function testInsertIncludeOnly(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insert([
                'table'   => 'users',
                'data'    => ['NAME' => 'inc', 'AGE' => 77],
                'alias'   => $this->alias(),
                'include' => ['NAME'],
            ]);

            $row = Base::row('select `NAME`,`AGE` from `users` where `ID_USER` = ' . $id, $this->alias());
            $this->assertSame('inc', $row['NAME']);
            $this->assertEquals(0, $row['AGE']); // AGE не вставлялся -> значение по умолчанию
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** exclude исключает указанные поля из вставки */
    public function testInsertExclude(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insert([
                'table'   => 'users',
                'data'    => ['NAME' => 'exc', 'AGE' => 77],
                'alias'   => $this->alias(),
                'exclude' => ['AGE'],
            ]);

            $row = Base::row('select `NAME`,`AGE` from `users` where `ID_USER` = ' . $id, $this->alias());
            $this->assertSame('exc', $row['NAME']);
            $this->assertEquals(0, $row['AGE']); // AGE исключён -> значение по умолчанию
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** Несуществующие в таблице поля игнорируются (Validate::keys) */
    public function testInsertUnknownFieldsIgnored(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insert([
                'table' => 'users',
                'data'  => ['NAME' => 'known', 'NO_SUCH_FIELD' => 123],
                'alias' => $this->alias(),
            ]);

            $row = Base::row('select `NAME`,`AGE` from `users` where `ID_USER` = ' . $id, $this->alias());
            $this->assertSame('known', $row['NAME']);
            $this->assertEquals(0, $row['AGE']);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** Если валидных полей нет — вставка не выполняется, возвращается -1 */
    public function testInsertEmptyValidDataReturnsMinusOne(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insert([
                'table' => 'users',
                'data'  => ['NO_SUCH_FIELD' => 1],
                'alias' => $this->alias(),
            ]);

            $this->assertSame(-1, $id);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** log = true выводит получившийся SQL-запрос */
    public function testInsertLogWritesQuery(): void
    {
        Base::startTransaction($this->alias());

        try {
            $log = $this->captureLog(function () {
                Table::insert([
                    'table' => 'users',
                    'data'  => ['NAME' => 'logged', 'AGE' => 5],
                    'alias' => $this->alias(),
                    'log'   => true,
                ]);
            });
        } finally {
            Base::rollback($this->alias());
        }

        $this->assertStringContainsString('insert into `users`', $log);
        $this->assertStringContainsString('?NAME', $log);
        $this->assertStringContainsString('?AGE', $log);
    }

    /** Неизвестный алиас соединения бросает ConnectError */
    public function testInsertNotConnectedAliasThrowsConnectError(): void
    {
        $this->expectException(ConnectError::class);

        Table::insert([
            'table' => 'users',
            'data'  => ['NAME' => 'x'],
            'alias' => 'alias-not-connected-' . uniqid(),
        ]);
    }

    /** Функциональное значение (EXPRESSION) подставляется в VALUES как есть */
    public function testInsertExpressionValue(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insert([
                'table' => 'users',
                'data'  => ['NAME' => 'expr-insert', 'AGE' => EXPRESSION('40 + 2')],
                'alias' => $this->alias(),
            ]);

            $row = Base::row('select `NAME`,`AGE` from `users` where `ID_USER` = ' . $id, $this->alias());
            $this->assertSame('expr-insert', $row['NAME']);
            $this->assertEquals(42, $row['AGE']);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** EXPRESSION-поле попадает в SQL выражением, без плейсхолдера */
    public function testInsertExpressionNotParameterizedInLog(): void
    {
        Base::startTransaction($this->alias());

        try {
            $log = $this->captureLog(function () {
                Table::insert([
                    'table'   => 'users',
                    'data'    => ['NAME' => 'expr-log', 'AGE' => EXPRESSION('40 + 2')],
                    'alias'   => $this->alias(),
                    'log'     => true,
                    'execute' => false,
                ]);
            });
        } finally {
            Base::rollback($this->alias());
        }

        $this->assertStringContainsString('40 + 2', $log);
        $this->assertStringNotContainsString('?AGE', $log);
        $this->assertStringContainsString('?NAME', $log);
    }
    /** include ограничивает список вставляемых полей (остальные — по умолчанию) */
    public function testInsertUUID(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insert_uuid([
                'table' => 'users',
                'data'  => ['NAME' => 'inc', 'AGE' => 77],
                'alias' => $this->alias(),
            ]);

            $row = Base::row('select `ID_USER`,`UUID` from `users` where `ID_USER` = ' . $id, $this->alias());

            $this->assertNotEmpty($row['UUID']);
            $this->assertGreaterThan($id, 1);

            Base::commit($this->alias());

        } catch (\Exception $e) {
            Base::rollback($this->alias());
        }
    }


}
