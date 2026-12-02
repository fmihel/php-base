<?php

/**
 * Пример конфигурации для интеграционных тестов.
 *
 * Скопируйте этот файл в tests/data/configBase.php и заполните своими данными.
 * Файл configBase.php добавлен в .gitignore и не должен попадать в репозиторий.
 *
 * Если файл configBase.php отсутствует - интеграционные тесты (tests/BaseTest.php)
 * будут пропущены (skipped), а unit-тесты парсера подготовленных выражений
 * (tests/PrepareTest.php) выполнятся в любом случае.
 */

return [
    'server'   => 'localhost',
    'user'     => 'root',
    'pass'     => '',
    'baseName' => 'test',
    'alias'    => 'test',
];
