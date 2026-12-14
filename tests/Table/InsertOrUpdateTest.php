<?php

namespace fmihel\base\test\Table;

use fmihel\base\Base;
use fmihel\base\Table;
use fmihel\base\exceptions\BaseNotConnect;
use fmihel\base\test\BaseTestCase;

use function fmihel\base\utils\EXPRESSION;

/**
 * Тесты метода Table::insertOrUpdate().
 *
 * insertOrUpdate() выполняет INSERT ... ON DUPLICATE KEY UPDATE:
 *   - если записи с таким ключом нет — создаёт новую;
 *   - если есть — обновляет (первичный ключ в UPDATE-части не участвует);
 *   - из $param['data'] берутся только реально существующие поля таблицы;
 *   - $param['include'] / $param['exclude'] управляют набором полей;
 *   - возвращает id записи, либо -1 если запрос не выполнен;
 *   - $param['log'] = true выводит получившийся SQL в лог.
 *
 * Тесты, меняющие данные, выполняются внутри транзакции и откатываются.
 */
class InsertOrUpdateTest extends BaseTestCase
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

    /** Без первичного ключа создаётся новая запись */
    public function testInsertsNewRow(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insertOrUpdate([
                'table' => 'users',
                'data'  => ['NAME' => 'iou-new', 'AGE' => 41],
                'alias' => $this->alias(),
            ]);

            $this->assertGreaterThan(0, $id);

            $row = Base::row('select `NAME`,`AGE` from `users` where `ID_USER` = ' . $id, $this->alias());
            $this->assertSame('iou-new', $row['NAME']);
            $this->assertEquals(41, $row['AGE']);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** При вставке новой записи возвращается LAST_INSERT_ID() */
    public function testReturnsInsertIdForNewRow(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insertOrUpdate([
                'table' => 'users',
                'data'  => ['NAME' => 'iou-id'],
                'alias' => $this->alias(),
            ]);
            $last = Base::value('select LAST_INSERT_ID()', $this->alias());

            $this->assertEquals($last, $id);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** При существующем ключе запись обновляется, а не создаётся */
    public function testUpdatesExistingRow(): void
    {
        Base::startTransaction($this->alias());

        try {
            Table::insertOrUpdate([
                'table' => 'users',
                'data'  => ['ID_USER' => 1, 'NAME' => 'renewed'],
                'alias' => $this->alias(),
            ]);

            $row = Base::row('select `NAME`,`AGE` from `users` where `ID_USER` = 1', $this->alias());
            $this->assertSame('renewed', $row['NAME']);
            $this->assertEquals(23, $row['AGE']); // AGE не передавали -> не менялся

            $count = Base::value('select count(*) from `users`', $this->alias());
            $this->assertEquals(3, $count); // новых строк не добавилось
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** В UPDATE-части первичный ключ не участвует */
    public function testExcludesPrimaryKeyFromUpdatePart(): void
    {
        Base::startTransaction($this->alias());

        try {
            $log = $this->captureLog(function () {
                Table::insertOrUpdate([
                    'table' => 'users',
                    'data'  => ['ID_USER' => 1, 'NAME' => 'z'],
                    'alias' => $this->alias(),
                    'log'   => true,
                ]);
            });
        } finally {
            Base::rollback($this->alias());
        }

        $marker = 'ON DUPLICATE KEY UPDATE';
        $pos    = strpos($log, $marker);

        $this->assertNotFalse($pos, 'Запрос должен содержать ' . $marker);

        $updatePart = substr($log, $pos + strlen($marker));

        $this->assertStringContainsString('`NAME`', $updatePart);
        $this->assertStringNotContainsString('ID_USER', $updatePart);
    }

    /** execute = false возвращает -1 и не меняет данные */
    public function testExecuteFalseReturnsMinusOne(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insertOrUpdate([
                'table'   => 'users',
                'data'    => ['ID_USER' => 1, 'NAME' => 'nope'],
                'alias'   => $this->alias(),
                'execute' => false,
            ]);

            $this->assertSame(-1, $id);

            $row = Base::row('select `NAME` from `users` where `ID_USER` = 1', $this->alias());
            $this->assertSame('mike', $row['NAME']);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** include ограничивает набор полей */
    public function testIncludeOnly(): void
    {
        Base::startTransaction($this->alias());

        try {
            Table::insertOrUpdate([
                'table'   => 'users',
                'data'    => ['ID_USER' => 2, 'NAME' => 'inc', 'AGE' => 555],
                'alias'   => $this->alias(),
                'include' => ['ID_USER', 'NAME'],
            ]);

            $row = Base::row('select `NAME`,`AGE` from `users` where `ID_USER` = 2', $this->alias());
            $this->assertSame('inc', $row['NAME']);
            $this->assertEquals(20, $row['AGE']); // AGE вне include -> не обновлялся
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** exclude исключает указанные поля из обработки */
    public function testExclude(): void
    {
        Base::startTransaction($this->alias());

        try {
            Table::insertOrUpdate([
                'table'   => 'users',
                'data'    => ['ID_USER' => 2, 'NAME' => 'exc', 'AGE' => 555],
                'alias'   => $this->alias(),
                'exclude' => ['AGE'],
            ]);

            $row = Base::row('select `NAME`,`AGE` from `users` where `ID_USER` = 2', $this->alias());
            $this->assertSame('exc', $row['NAME']);
            $this->assertEquals(20, $row['AGE']); // AGE исключён -> не обновлялся
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** Несуществующие в таблице поля игнорируются (Validate::keys) */
    public function testUnknownFieldsIgnored(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insertOrUpdate([
                'table' => 'users',
                'data'  => ['NAME' => 'known', 'NO_SUCH_FIELD' => 5],
                'alias' => $this->alias(),
            ]);

            $this->assertGreaterThan(0, $id);

            $row = Base::row('select `NAME` from `users` where `ID_USER` = ' . $id, $this->alias());
            $this->assertSame('known', $row['NAME']);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** Если валидных полей нет — запрос не выполняется, возвращается -1 */
    public function testEmptyValidDataReturnsMinusOne(): void
    {
        Base::startTransaction($this->alias());

        try {
            $id = Table::insertOrUpdate([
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
    public function testLogWritesQuery(): void
    {
        Base::startTransaction($this->alias());

        try {
            $log = $this->captureLog(function () {
                Table::insertOrUpdate([
                    'table' => 'users',
                    'data'  => ['NAME' => 'logged', 'AGE' => 7],
                    'alias' => $this->alias(),
                    'log'   => true,
                ]);
            });
        } finally {
            Base::rollback($this->alias());
        }

        $this->assertStringContainsString('INSERT INTO `users`', $log);
        $this->assertStringContainsString('?NAME', $log);
        $this->assertStringContainsString('ON DUPLICATE KEY UPDATE', $log);
    }

    /** Неизвестный алиас соединения бросает BaseNotConnect */
    public function testNotConnectedAliasThrowsBaseNotConnect(): void
    {
        $this->expectException(BaseNotConnect::class);

        Table::insertOrUpdate([
            'table' => 'users',
            'data'  => ['NAME' => 'x'],
            'alias' => 'alias-not-connected-' . uniqid(),
        ]);
    }

    /** Функциональное значение (EXPRESSION) применяется при обновлении существующей записи */
    public function testExpressionUpdatesExistingRow(): void
    {
        Base::startTransaction($this->alias());

        try {
            Table::insertOrUpdate([
                'table' => 'users',
                'data'  => ['ID_USER' => 1, 'AGE' => EXPRESSION('40 + 2')],
                'alias' => $this->alias(),
            ]);

            $row = Base::row('select `AGE` from `users` where `ID_USER` = 1', $this->alias());
            $this->assertEquals(42, $row['AGE']);
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** EXPRESSION подставляется и в VALUES, и в ON DUPLICATE KEY UPDATE, без плейсхолдера */
    public function testExpressionInBothParts(): void
    {
        Base::startTransaction($this->alias());

        try {
            $log = $this->captureLog(function () {
                Table::insertOrUpdate([
                    'table'   => 'users',
                    'data'    => ['ID_USER' => 1, 'NAME' => 'expr-iou', 'AGE' => EXPRESSION('40 + 2')],
                    'alias'   => $this->alias(),
                    'log'     => true,
                    'execute' => false,
                ]);
            });
        } finally {
            Base::rollback($this->alias());
        }

        $this->assertStringNotContainsString('?AGE', $log);
        // выражение встречается дважды: в VALUES и в ON DUPLICATE KEY UPDATE
        $this->assertSame(2, substr_count($log, '40 + 2'));
    }
}
