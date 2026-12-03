<?php

/**
 * Переинициализация базы для примеров работы с обёрткой fmihel/base.
 *
 * Скрипт приводи базу в исходное состояние:
 *   1) удаляет таблицы;
 *   2) создаёт их заново по описанию из test-base-struct.php;
 *   3) наполняет исходными данными.
 *
 * Описание структуры и данных (test-base-struct.php) снято из базы `test`
 * и служит эталоном для инициализации.
 *
 * Запуск:  php examples/bootstrap.php
 *
 * После этого можно запускать примеры, например:
 *   php examples/01_simple/index.php
 */

use fmihel\base\Base;

require_once __DIR__ . '/../../vendor/autoload.php';
require_once __DIR__ . '/../config.php';

// эталонная структура/данные базы test
$dataFile = __DIR__ . '/test-base-struct.php';
if (! is_file($dataFile)) {
    fwrite(STDERR, "bootstrap: не найден файл описания структуры: $dataFile" . PHP_EOL);
    exit(1);
}
/** @var array $structure */
$structure = require $dataFile;

$alias = config['alias'];

// подключение (реальное соединение произойдёт при первом запросе)
Base::connect(config['server'], config['user'], config['pass'], config['baseName'], $alias);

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

Base::disconnect($alias);

echo 'test-base-recreate: база `' . config['baseName'] . '` переинициализирована'
. ' (' . count($structure['order']) . ' таблиц: ' . implode(', ', $structure['order']) . ')'
    . PHP_EOL;
