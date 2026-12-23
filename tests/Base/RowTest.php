<?php

namespace fmihel\base\test\Base;

use fmihel\base\Base;
use fmihel\base\exceptions\BaseException;
use fmihel\base\exceptions\ConnectError;
use fmihel\base\test\BaseTestCase;

/**
 * Тесты метода Base::row().
 *
 * row() возвращает первую строку запроса. Если результат пустой/ошибочный —
 * возвращает $param['default'], а если default не задан (или равен
 * Base::EXCEPTION) — бросает BaseException.
 */
class RowTest extends BaseTestCase
{
    /** Возвращает первую строку выборки */
    public function testReturnsFirstRow(): void
    {
        $row = Base::row('select * from `users` order by `ID_USER`', $this->alias());

        $this->assertIsArray($row);
        $this->assertSame('mike', $row['NAME']);
        $this->assertEquals(1, $row['ID_USER']);
    }

    /** Из множества строк возвращается только первая */
    public function testOnlyFirstRowFromMany(): void
    {
        $row = Base::row('select `NAME` from `users` order by `ID_USER`', $this->alias());

        $this->assertSame(['NAME' => 'mike'], $row);
    }

    /** Работа с условием WHERE */
    public function testWithWhere(): void
    {
        $row = Base::row('select `AGE` from `users` where `NAME` = "boris"', $this->alias());

        $this->assertEquals(55, $row['AGE']);
    }

    /** Пустой результат возвращает [] */
    public function testEmptyResult(): void
    {
        $row = Base::row('select * from `users` where `ID_USER` = 999999', $this->alias());
        $this->assertEquals([], $row);
    }


    /** Ошибка SQL без default бросает BaseException */
    public function testSqlErrorThrowsBaseException(): void
    {
        $this->expectException(BaseException::class);

        Base::row('select * from `no_such_table_xyz`', $this->alias());
    }

    /** Запрос по неизвестному алиасу бросает ConnectError */
    public function testNotConnectedAlias(): void
    {
        $this->expectException(ConnectError::class);

        Base::row('select 1', 'alias-not-connected-' . uniqid());
    }
}
