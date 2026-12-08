<?php

namespace fmihel\base\test\Base;

use fmihel\base\Base;
use fmihel\base\exceptions\BaseException;
use fmihel\base\exceptions\BaseNotConnect;
use fmihel\base\test\BaseTestCase;

/**
 * Тесты метода Base::query().
 *
 * query() выполняет простой запрос без шаблонов:
 *   - для выборок возвращает mysqli_result;
 *   - для модифицирующих запросов возвращает true;
 *   - при ошибке SQL бросает BaseException;
 *   - при отсутствии подключения по алиасу бросает BaseNotConnect.
 */
class QueryTest extends BaseTestCase
{
    /** SELECT возвращает объект mysqli_result с ожидаемым числом строк */
    public function testSelectReturnsMysqliResult(): void
    {
        $result = Base::query('select * from `users` order by `ID_USER`', $this->alias());

        $this->assertInstanceOf(\mysqli_result::class, $result);
        $this->assertSame(3, mysqli_num_rows($result));

        mysqli_free_result($result);
    }

    /** Содержимое строки результата читается через Base::read() */
    public function testSelectRowContent(): void
    {
        $result = Base::query('select `NAME`,`AGE` from `users` where `ID_USER` = 1', $this->alias());
        $row    = Base::read($result);

        $this->assertSame('mike', $row['NAME']);
        $this->assertEquals(23, $row['AGE']);

        mysqli_free_result($result);
    }

    /** Немодифицирующий результат (не выборка) возвращает true */
    public function testNonSelectReturnsTrue(): void
    {
        $result = Base::query('set @php_base_test = 1', $this->alias());

        $this->assertTrue($result);
    }

    /** Неверный SQL бросает BaseException */
    public function testInvalidSqlThrowsBaseException(): void
    {
        $this->expectException(BaseException::class);

        Base::query('select * from `no_such_table_xyz`', $this->alias());
    }

    /** Сообщение об ошибке SQL не пустое */
    public function testErrorMessageNotEmpty(): void
    {
        try {
            Base::query('select * from `no_such_table_xyz`', $this->alias());
            $this->fail('Ожидалось исключение BaseException');
        } catch (BaseException $e) {
            $this->assertNotSame('', $e->getMessage());
        }
    }

    /** Некорректный синтаксис запроса бросает BaseException */
    public function testSyntaxErrorThrowsBaseException(): void
    {
        $this->expectException(BaseException::class);

        Base::query('this is not sql', $this->alias());
    }

    /** Запрос по неизвестному алиасу без connect бросает BaseNotConnect */
    public function testNotConnectedAliasThrowsBaseNotConnect(): void
    {
        $this->expectException(BaseNotConnect::class);

        Base::query('select 1', 'alias-not-connected-' . uniqid());
    }

    /** После вычитывания всех строк read() возвращает null */
    public function testReadReturnsNullAfterEnd(): void
    {
        $result = Base::query('select * from `users` where `ID_USER` = 1', $this->alias());

        $this->assertIsArray(Base::read($result));
        $this->assertNull(Base::read($result));

        mysqli_free_result($result);
    }
}
