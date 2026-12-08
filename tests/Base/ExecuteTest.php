<?php

namespace fmihel\base\test\Base;

use fmihel\base\Base;
use fmihel\base\PreparedStatement;
use fmihel\base\exceptions\BaseException;
use fmihel\base\exceptions\ParamNotDefined;
use fmihel\base\test\BaseTestCase;

/**
 * Тесты метода Base::execute() (подготовленные запросы prepare/execute).
 *
 * prepare() фиксирует шаблон и стиль плейсхолдеров:
 *   - позиционный:  values (?,?)
 *   - именованный:  values (?name,?age)
 *
 * execute() выполняет подготовленный запрос, привязывая значения:
 *   - для именованного стиля — по именам плейсхолдеров;
 *   - для позиционного — в порядке ключей $MeanValue.
 * Для выборок возвращает mysqli_result, для модифицирующих запросов — true.
 *
 * Отдельно проверяется работа с бинарными данными (blob) и полями дат.
 *
 * Тесты, меняющие данные, выполняются внутри транзакции и откатываются
 * (rollback), чтобы не влиять на другие тесты.
 */
class ExecuteTest extends BaseTestCase
{
    // =========================================================================
    // prepare() — базовые проверки
    // =========================================================================

    /** prepare() возвращает объект PreparedStatement с определённым стилем */
    public function testPrepareReturnsPreparedStatementNamed(): void
    {
        $stmt = Base::prepare('update `users` set `NAME` = ?NAME where `ID_USER` = ?ID_USER', $this->alias());

        $this->assertInstanceOf(PreparedStatement::class, $stmt);
        $this->assertSame(PreparedStatement::STYLE_NAMED, $stmt->style());
        $this->assertSame(['NAME', 'ID_USER'], $stmt->names());

        $stmt->close();
    }

    /** Позиционный шаблон определяет стиль position и пустой список имён */
    public function testPrepareReturnsPreparedStatementPosition(): void
    {
        $stmt = Base::prepare('update `users` set `NAME` = ? where `ID_USER` = ?', $this->alias());

        $this->assertSame(PreparedStatement::STYLE_POSITION, $stmt->style());
        $this->assertSame([], $stmt->names());

        $stmt->close();
    }

    /** Смешивание позиционных и именованных плейсхолдеров бросает BaseException */
    public function testPrepareMixedStylesThrowsBaseException(): void
    {
        $this->expectException(BaseException::class);

        Base::prepare('update `users` set `NAME` = ?NAME where `ID_USER` = ?', $this->alias());
    }

    // =========================================================================
    // execute() — модифицирующие запросы
    // =========================================================================

    /** Именованный UPDATE возвращает true и меняет данные */
    public function testExecuteNamedUpdateReturnsTrue(): void
    {
        Base::startTransaction($this->alias());

        try {
            $stmt = Base::prepare('update `users` set `NAME` = ?NAME where `ID_USER` = ?ID_USER', $this->alias());

            $result = Base::execute($stmt, ['NAME' => 'Mike-test', 'ID_USER' => 1]);

            $this->assertTrue($result);
            $this->assertSame('Mike-test', Base::value('select `NAME` from `users` where `ID_USER` = 1', $this->alias()));

            $stmt->close();
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** Один подготовленный запрос можно переиспользовать для разных наборов данных */
    public function testExecuteReuseSameStatement(): void
    {
        Base::startTransaction($this->alias());

        try {
            $stmt = Base::prepare('update `users` set `NAME` = ?NAME where `ID_USER` = ?ID_USER', $this->alias());

            Base::execute($stmt, ['NAME' => 'U1', 'ID_USER' => 1]);
            Base::execute($stmt, ['NAME' => 'U2', 'ID_USER' => 2]);
            Base::execute($stmt, ['NAME' => 'U3', 'ID_USER' => 3]);

            $names = Base::rows('select `NAME` from `users` order by `ID_USER`', $this->alias());

            $this->assertSame(['U1', 'U2', 'U3'], array_column($names, 'NAME'));

            $stmt->close();
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** Позиционный UPDATE берёт значения в порядке ключей $MeanValue */
    public function testExecutePositionalUpdate(): void
    {
        Base::startTransaction($this->alias());

        try {
            $stmt = Base::prepare('update `users` set `NAME` = ? where `ID_USER` = ?', $this->alias());

            $result = Base::execute($stmt, ['Boris-pos', 3]);

            $this->assertTrue($result);
            $this->assertSame('Boris-pos', Base::value('select `NAME` from `users` where `ID_USER` = 3', $this->alias()));

            $stmt->close();
        } finally {
            Base::rollback($this->alias());
        }
    }

    // =========================================================================
    // execute() — выборки
    // =========================================================================

    /** Именованный SELECT через execute() возвращает mysqli_result */
    public function testExecuteSelectReturnsMysqliResult(): void
    {
        $stmt = Base::prepare('select * from `users` where `AGE` > ?minAge order by `ID_USER`', $this->alias());

        $result = Base::execute($stmt, ['minAge' => 21]);

        $this->assertInstanceOf(\mysqli_result::class, $result);

        $rows = [];
        while (($row = Base::read($result)) !== null) {
            $rows[] = $row;
        }

        $this->assertSame(['mike', 'boris'], array_column($rows, 'NAME'));

        mysqli_free_result($result);
        $stmt->close();
    }

    /** Позиционный SELECT через execute() возвращает mysqli_result */
    public function testExecutePositionalSelectReturnsMysqliResult(): void
    {
        $stmt = Base::prepare('select `NAME` from `users` where `ID_USER` = ?', $this->alias());

        $result = Base::execute($stmt, [2]);

        $this->assertInstanceOf(\mysqli_result::class, $result);

        $row = Base::read($result);
        $this->assertSame(['NAME' => 'soma'], $row);

        mysqli_free_result($result);
        $stmt->close();
    }

    // =========================================================================
    // execute() — ошибки
    // =========================================================================

    /** Передача не-PreparedStatement в execute() бросает BaseException */
    public function testExecuteInvalidStatementThrowsBaseException(): void
    {
        $this->expectException(BaseException::class);

        Base::execute('not-a-prepared-statement', []);
    }

    /** Отсутствие значения для именованного плейсхолдера бросает ParamNotDefined */
    public function testExecuteMissingNamedParamThrowsParamNotDefined(): void
    {
        $stmt = Base::prepare('update `users` set `NAME` = ?NAME where `ID_USER` = ?ID_USER', $this->alias());

        try {
            $this->expectException(ParamNotDefined::class);
            Base::execute($stmt, ['NAME' => 'no-id']);
        } finally {
            $stmt->close();
        }
    }

    // =========================================================================
    // Бинарные данные (blob) и даты
    // =========================================================================

    /** Таблица products содержит поля blob (DATA) и date (DATE_CREATE) */
    public function testProductsTableHasBlobAndDateColumns(): void
    {
        $fields = Base::fieldsInfo('products', $this->alias(), 'short', true);
        $types  = Base::fieldsInfo('products', $this->alias(), 'types', true);

        $this->assertContains('DATA', $fields);
        $this->assertContains('DATE_CREATE', $fields);

        $this->assertSame('blob', $types['DATA']);
        $this->assertSame('date', $types['DATE_CREATE']);
    }

    /** Эталонные значения blob и даты из products читаются без искажений */
    public function testExistingBlobAndDateValues(): void
    {
        $row = Base::row('select `DATA`,`DATE_CREATE` from `products` where `ID_PRODUCT` = 1', $this->alias());

        $this->assertSame('data-of-apple', $row['DATA']);
        $this->assertSame('2026-12-01', $row['DATE_CREATE']);
    }

    /** Именованный INSERT записывает бинарный blob и дату */
    public function testExecuteNamedInsertBlobAndDate(): void
    {
        Base::startTransaction($this->alias());

        try {
            $blob = "binary\x00\x01\x02data\xFF";
            $date = '2026-05-05';

            $stmt = Base::prepare(
                'insert into `products` (`NAME`,`PRICE`,`DATA`,`DATE_CREATE`) values (?NAME,?PRICE,?DATA,?DATE_CREATE)',
                $this->alias()
            );

            $result = Base::execute($stmt, [
                'NAME'        => 'blob-item',
                'PRICE'       => 5,
                'DATA'        => $blob,
                'DATE_CREATE' => $date,
            ]);

            $this->assertTrue($result);

            $id  = Base::value('select LAST_INSERT_ID()', $this->alias());
            $row = Base::row('select `NAME`,`DATA`,`DATE_CREATE` from `products` where `ID_PRODUCT` = ' . $id, $this->alias());

            $this->assertSame('blob-item', $row['NAME']);
            $this->assertSame($blob, $row['DATA']);
            $this->assertSame($date, $row['DATE_CREATE']);

            $stmt->close();
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** Позиционный INSERT записывает blob и дату */
    public function testExecutePositionalInsertBlobAndDate(): void
    {
        Base::startTransaction($this->alias());

        try {
            $blob = 'pos-blob-' . random_bytes(4);
            $date = '2026-06-06';

            $stmt = Base::prepare(
                'insert into `products` (`NAME`,`PRICE`,`DATA`,`DATE_CREATE`) values (?,?,?,?)',
                $this->alias()
            );

            $result = Base::execute($stmt, ['pos-item', 7, $blob, $date]);

            $this->assertTrue($result);

            $id  = Base::value('select LAST_INSERT_ID()', $this->alias());
            $row = Base::row('select `NAME`,`DATA`,`DATE_CREATE` from `products` where `ID_PRODUCT` = ' . $id, $this->alias());

            $this->assertSame('pos-item', $row['NAME']);
            $this->assertSame($blob, $row['DATA']);
            $this->assertSame($date, $row['DATE_CREATE']);

            $stmt->close();
        } finally {
            Base::rollback($this->alias());
        }
    }

    /** Обновление blob и даты именованным prepare сохраняет новые значения */
    public function testExecuteUpdateBlobAndDate(): void
    {
        Base::startTransaction($this->alias());

        try {
            $blob = 'updated-blob-' . random_bytes(4);
            $date = '2026-09-09';

            $stmt = Base::prepare(
                'update `products` set `DATA` = ?DATA, `DATE_CREATE` = ?DATE_CREATE where `ID_PRODUCT` = ?ID_PRODUCT',
                $this->alias()
            );

            Base::execute($stmt, [
                'DATA'        => $blob,
                'DATE_CREATE' => $date,
                'ID_PRODUCT'  => 2,
            ]);

            $row = Base::row('select `DATA`,`DATE_CREATE` from `products` where `ID_PRODUCT` = 2', $this->alias());

            $this->assertSame($blob, $row['DATA']);
            $this->assertSame($date, $row['DATE_CREATE']);

            $stmt->close();
        } finally {
            Base::rollback($this->alias());
        }
    }
}
