<?php

/**
 * Переинициализация базы для тестов обёртки fmihel/base.
 *
 * Приводит базу к исходному состоянию:
 *   1) удаляет таблицы;
 *   2) создаёт их заново по описанию из test-base-struct.php;
 *   3) наполняет исходными данными.
 *
 * Описание структуры и данных (test-base-struct.php) снято из базы `test`
 * и служит эталоном для инициализации.
 *
 * Файл можно использовать двумя способами:
 *   1) как самостоятельный скрипт:
 *        php tests/data/test-base-recreate.php
 *   2) как библиотеку (для bootstrap тестов), вызывая функцию base_recreate():
 *        require 'tests/data/config.php';
 *        require 'tests/data/test-base-recreate.php';
 *        base_recreate(config);
 */

use fmihel\base\Base;

/**
 * Пересоздаёт базу по эталонной структуре и наполняет её данными.
 *
 * @param  array $config конфигурация подключения:
 *                       ['server'=>..,'user'=>..,'pass'=>..,'baseName'=>..,'alias'=>..]
 * @return int   количество созданных таблиц
 */
function base_recreate(array $config): int
{
    // эталонная структура/данные базы test
    $dataFile = __DIR__ . '/test-base-struct.php';
    if (! is_file($dataFile)) {
        throw new RuntimeException("не найден файл описания структуры: $dataFile");
    }
    /** @var array $structure */
    $structure = require $dataFile;

    $alias = $config['alias'];

    // подключение (реальное соединение произойдёт при первом запросе)
    Base::connect($config['server'], $config['user'], $config['pass'], $config['baseName'], $alias);

    // отключаем проверку внешних ключей на время пересоздания таблиц
    Base::query('SET FOREIGN_KEY_CHECKS = 0', $alias);

    // 1. удаляем таблицы в порядке, обратном порядку создания
    foreach (array_reverse($structure['order']) as $table) {
        Base::query('DROP TABLE IF EXISTS `' . $table . '`', $alias);
    }

    // 2. создаём таблицы
    foreach ($structure['order'] as $table) {
        Base::query($structure['tables'][$table]['create'], $alias);
    }

    // 3. наполняем таблицы данными (через подготовленные запросы обёртки)
    foreach ($structure['order'] as $table) {
        $info = $structure['tables'][$table];

        if (empty($info['rows'])) {
            continue;
        }

        $columns = $info['columns'];

        $fields       = '`' . implode('`,`', $columns) . '`';
        $placeholders = [];
        foreach ($columns as $column) {
            $placeholders[] = '?' . $column; // именованные плейсхолдеры
        }

        $sql  = 'insert into `' . $table . '` (' . $fields . ') values (' . implode(',', $placeholders) . ')';
        $stmt = Base::prepare($sql, $info['rows'][0], $alias);

        foreach ($info['rows'] as $row) {
            Base::execute($stmt, $row);
        }

        $stmt->close();
    }

    // возвращаем проверку внешних ключей
    Base::query('SET FOREIGN_KEY_CHECKS = 1', $alias);

    return count($structure['order']);
}

// запуск в режиме самостоятельного скрипта
if (PHP_SAPI === 'cli'
    && isset($argv[0])
    && realpath($argv[0]) !== false
    && realpath($argv[0]) === realpath(__FILE__)) {

    require_once __DIR__ . '/../../vendor/autoload.php';
    require_once __DIR__ . '/config.php';

    try {
        $count = base_recreate(config);
        echo 'test-base-recreate: база `' . config['baseName'] . '` переинициализирована'
            . ' (' . $count . ' таблиц)' . PHP_EOL;
    } catch (Throwable $e) {
        fwrite(STDERR, 'test-base-recreate: ' . $e->getMessage() . PHP_EOL);
        exit(1);
    }
}
