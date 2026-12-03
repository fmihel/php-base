<?php
namespace fmihel\base\test;

use fmihel\base\Base;
use PHPUnit\Framework\TestCase;

/**
 * Базовый класс тестов.
 *
 * Использует конфиг из tests/data/config.php (константа config),
 * который подключается в tests/bootstrap.php.
 */
abstract class BaseTestCase extends TestCase
{
    /** @var string алиас тестового соединения */
    protected static $alias;

    public static function setUpBeforeClass(): void
    {
        parent::setUpBeforeClass();

        self::$alias = config['alias'];

        Base::connect(
            config['server'],
            config['user'],
            config['pass'],
            config['baseName'],
            self::$alias
        );
    }

    /** Алиас тестового соединения */
    protected function alias(): string
    {
        return self::$alias;
    }
}
