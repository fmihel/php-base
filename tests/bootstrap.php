<?php

/**
 * Bootstrap тестов php-base.
 *
 * Подключает автозагрузчик, конфиг тестовой базы из tests/data/
 * и приводит базу к исходному состоянию (эталонная структура + данные).
 */

require_once __DIR__ . '/../vendor/autoload.php';

// конфиг тестовой базы: server / user / pass / baseName / alias
require_once __DIR__ . '/data/config.php';

// функция base_recreate() из tests/data/test-base-recreate.php
require_once __DIR__ . '/data/test-base-recreate.php';

// приводим тестовую базу к эталонному состоянию перед прогоном тестов
base_recreate(config);
