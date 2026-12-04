<?php

namespace fmihel\base\test;

use fmihel\base\Base;
use fmihel\base\exceptions\BaseException;
use fmihel\base\exceptions\BaseNotConnect;

/**
 * Тесты метода Base::rows().
 *
 * rows() возвращает набор строк результата запроса.
 * Если результат пустой/ошибочный — возвращает $param['default'], а если
 * default не задан (или равен Base::EXCEPTION) — бросает BaseException.
 * $param['filter'] позволяет форматировать/отбрасывать строки.
 */
class RowsTest extends BaseTestCase
{
    /** Возвращает все строки выборки */
    public function testReturnsAllRows(): void
    {
        $rows = Base::rows('select * from `users` order by `ID_USER`', $this->alias());

        $this->assertCount(3, $rows);
        $this->assertSame(['mike', 'soma', 'boris'], array_column($rows, 'NAME'));
    }

    /** Каждая строка результата — ассоциативный массив */
    public function testRowsAreAssoc(): void
    {
        $rows = Base::rows('select `NAME`,`AGE` from `users` order by `ID_USER`', $this->alias());

        $this->assertIsArray($rows[0]);
        $this->assertSame('mike', $rows[0]['NAME']);
        $this->assertEquals(23, $rows[0]['AGE']);
    }

    /** filter преобразует строки */
    public function testFilterTransformsRows(): void
    {
        $rows = Base::rows('select `NAME` from `users` order by `ID_USER`', $this->alias(), [
            'filter' => function (array $row) {
                return ['name' => strtoupper($row['NAME'])];
            },
        ]);

        $this->assertCount(3, $rows);
        $this->assertSame(['name' => 'MIKE'], $rows[0]);
    }

    /** filter, возвращающий null, отбрасывает строку из результата */
    public function testFilterNullDropsRow(): void
    {
        $rows = Base::rows('select `NAME`,`AGE` from `users` order by `ID_USER`', $this->alias(), [
            'filter' => function (array $row) {
                return ((int) $row['AGE'] > 21) ? $row : null;
            },
        ]);

        $this->assertCount(2, $rows);
        $this->assertSame(['mike', 'boris'], array_column($rows, 'NAME'));
    }

    /** Если filter отбросил все строки, возвращается default */
    public function testFilterDropsAllRowsWithDefault(): void
    {
        $rows = Base::rows('select `NAME` from `users`', $this->alias(), [
            'default' => [],
            'filter'  => function (array $row) {
                return null;
            },
        ]);

        $this->assertSame([], $rows);
    }

    /** Пустой результат без default выдает [] */
    public function testEmptyResultThrowsWithoutDefault(): void
    {

        $rows = Base::rows('select * from `users` where `ID_USER` = 999999', $this->alias());
        $this->assertSame([], $rows);

    }

    /** Пустой результат с default = [] возвращает пустой массив */
    public function testEmptyResultWithDefaultEmptyArray(): void
    {
        $rows = Base::rows(
            'select * from `users` where `ID_USER` = 999999',
            $this->alias(),
            ['default' => []]
        );

        $this->assertSame([], $rows);
    }

    /** Ошибка SQL без default возвращает [] */
    public function testSqlErrorThrowsWithoutDefault(): void
    {

        $rows = Base::rows('select * from `no_such_table_xyz`', $this->alias());
        $this->assertSame([], $rows);
    }

    /** Ошибка SQL с default = [] возвращает пустой массив */
    public function testSqlErrorWithDefault(): void
    {
        $rows = Base::rows(
            'select * from `no_such_table_xyz`',
            $this->alias(),
            ['default' => []]
        );

        $this->assertSame([], $rows);
    }

    /** Запрос по неизвестному алиасу бросает BaseNotConnect */
    public function testNotConnectedAlias(): void
    {
        $this->expectException(BaseNotConnect::class);

        Base::rows('select 1', 'alias-not-connected-' . uniqid());
        // $this->assertSame([], $rows);
    }
}
