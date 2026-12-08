<?php

namespace fmihel\base\test\Base;

use fmihel\base\Base;
use fmihel\base\exceptions\BaseException;
use fmihel\base\exceptions\BaseNotConnect;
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

    /** Пустой результат без default бросает BaseException */
    public function testEmptyResultThrowsByDefault(): void
    {
        $this->expectException(BaseException::class);

        Base::row('select * from `users` where `ID_USER` = 999999', $this->alias());
    }

    /** Пустой результат с default = null возвращает null */
    public function testEmptyResultWithDefaultNull(): void
    {
        $row = Base::row(
            'select * from `users` where `ID_USER` = 999999',
            $this->alias(),
            ['default' => null]
        );

        $this->assertNull($row);
    }

    /** Пустой результат с произвольным default возвращает его */
    public function testEmptyResultWithDefaultValue(): void
    {
        $row = Base::row(
            'select * from `users` where `ID_USER` = 999999',
            $this->alias(),
            ['default' => 'no-data']
        );

        $this->assertSame('no-data', $row);
    }

    /** Ошибка SQL с default не бросает исключение, а возвращает default */
    public function testSqlErrorWithDefault(): void
    {
        $row = Base::row(
            'select * from `no_such_table_xyz`',
            $this->alias(),
            ['default' => []]
        );

        $this->assertSame([], $row);
    }

    /** Ошибка SQL без default бросает BaseException */
    public function testSqlErrorThrowsWithoutDefault(): void
    {
        $this->expectException(BaseException::class);

        Base::row('select * from `no_such_table_xyz`', $this->alias());
    }

    /** Запрос по неизвестному алиасу бросает BaseNotConnect */
    public function testNotConnectedAlias(): void
    {
        $this->expectException(BaseNotConnect::class);

        Base::row('select 1', 'alias-not-connected-' . uniqid());
    }
}
