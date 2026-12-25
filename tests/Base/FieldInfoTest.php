<?php

namespace fmihel\base\test\Base;

use fmihel\base\Base;
use fmihel\base\exceptions\BaseException;
use fmihel\base\test\BaseTestCase;

/**
 * Тесты метода Base::fieldsInfo().
 *
 * fieldsInfo() возвращает информацию о полях таблицы в одном из трёх видов:
 *   - 'short' — список имён полей;
 *   - 'types' — хеш [ИмяПоля => Тип];
 *   - 'full'  — массив строк, как их вернул SHOW COLUMNS.
 *
 * Данные кэшируются на уровне соединения: повторный вызов без $refresh
 * не обращается к базе, а $refresh = true перечитывает структуру.
 * При ошибке (нет таблицы) бросает BaseException.
 */
class FieldInfoTest extends BaseTestCase
{
    /** Имя временной таблицы для проверки кэша/обновления */
    private const TABLE = 'field_info_test';

    /** Удаляет временную таблицу после каждого теста (если создавалась) */
    protected function tearDown(): void
    {
        Base::query('DROP TABLE IF EXISTS `' . self::TABLE . '`', $this->alias());
        parent::tearDown();
    }

    /** Режим 'short' возвращает простой список имён полей в порядке таблицы */
    public function testShortReturnsFieldNames(): void
    {
        $fields = Base::fieldsInfo('users', $this->alias(), 'short', true);

        $this->assertSame(['ID_USER', 'NAME', 'AGE','UUID', 'LAST_MODIFY'], $fields);
    }

    /** infoType по умолчанию — 'short' */
    public function testDefaultTypeIsShort(): void
    {
        $this->assertSame(
            Base::fieldsInfo('users', $this->alias(), 'short', true),
            Base::fieldsInfo('users', $this->alias())
        );
    }

    /** Неизвестный infoType трактуется как 'short' */
    public function testUnknownTypeBehavesAsShort(): void
    {
        $this->assertSame(
            Base::fieldsInfo('users', $this->alias(), 'short', true),
            Base::fieldsInfo('users', $this->alias(), 'unknown', true)
        );
    }

    /** Режим 'types' возвращает хеш [ИмяПоля => Тип] */
    public function testTypesReturnsFieldTypeHash(): void
    {
        $types = Base::fieldsInfo('users', $this->alias(), 'types', true);

        $this->assertIsArray($types);
        $this->assertSame('int(11)', $types['ID_USER']);
        $this->assertSame('varchar(32)', $types['NAME']);
        $this->assertSame('int(11)', $types['AGE']);
        $this->assertSame('varchar(32)', $types['UUID']);
        $this->assertSame(['ID_USER', 'NAME', 'AGE','UUID', 'LAST_MODIFY'], array_keys($types));
    }

    /** Режим 'full' возвращает строки SHOW COLUMNS с ключами Field/Type/Null/Key/Default/Extra */
    public function testFullReturnsShowColumnsRows(): void
    {
        $full = Base::fieldsInfo('users', $this->alias(), 'full', true);

        $this->assertIsArray($full);
        $this->assertCount(5, $full);
        $this->assertIsArray($full[0]);

        foreach (['Field', 'Type', 'Null', 'Key', 'Default', 'Extra'] as $key) {
            $this->assertArrayHasKey($key, $full[0]);
        }

        $this->assertSame('ID_USER', $full[0]['Field']);
        $this->assertSame('int(11)', $full[0]['Type']);
        $this->assertSame('PRI', $full[0]['Key']);

        $this->assertSame(
            ['ID_USER', 'NAME', 'AGE','UUID', 'LAST_MODIFY'],
            array_column($full, 'Field')
        );
    }

    /** Данные кэшируются: без $refresh структура не перечитывается */
    public function testCacheIsUsedUntilRefresh(): void
    {
        try {
            Base::query('CREATE TABLE `' . self::TABLE . '` (`A` int(11) NOT NULL)', $this->alias());

            // первый вызов — читаем из базы
            $before = Base::fieldsInfo(self::TABLE, $this->alias(), 'short', true);
            $this->assertSame(['A'], $before);

            // меняем структуру таблицы
            Base::query('ALTER TABLE `' . self::TABLE . '` ADD `B` varchar(8) NOT NULL', $this->alias());

            // без refresh — отдаётся закэшированное значение
            $cached = Base::fieldsInfo(self::TABLE, $this->alias(), 'short');
            $this->assertSame(['A'], $cached);

            // с refresh — структура перечитывается из базы
            $refreshed = Base::fieldsInfo(self::TABLE, $this->alias(), 'short', true);
            $this->assertSame(['A', 'B'], $refreshed);
        } finally {
            Base::query('DROP TABLE IF EXISTS `' . self::TABLE . '`', $this->alias());
        }
    }

    /** Обращение к несуществующей таблице бросает BaseException */
    public function testUnknownTableThrowsBaseException(): void
    {
        $this->expectException(BaseException::class);

        Base::fieldsInfo('no_such_table_xyz', $this->alias(), 'short', true);
    }
}
