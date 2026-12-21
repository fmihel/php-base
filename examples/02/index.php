<?php

/**
 * пример выполнеия запроса вставки
 */

use fmihel\base\Base;
use fmihel\console;

require_once __DIR__ . '/../../vendor/autoload.php';
require_once __DIR__ . '/../config.php';

Base::connect(config['server'], config['user'], config['pass'], config['baseName'], config['alias']);
try {
    Base::query('insert into `users` (NAME,AGE) value ("NEW",56) ', 'test');

    $rows = Base::rows('select * from `users`', 'test');
    console::table($rows);

    $value = Base::value('select NAME,AGE from `users` where ID_USER = 2', 'test', ['field' => 'AGE']);
    console::log("value = $value");

    $value = Base::value('select NAME,AGE from `users` where ID_USER = 2', 'test');
    console::log("value = $value");

    $value = Base::value('select NAME,AGE from `users` where ID_USER = 2', 'test', ['field' => 'BOB','default' => 'noname']);
    console::log("value = $value");

    $value = Base::value('select NAME,AGE from `users` where ID_USER = 20', 'test', ['default' => 'noname']);
    console::log("value = $value");

    $value = Base::value('selectz NAME,AGE from `users` where ID_USER = 20', 'test', ['default' => 'noname']);
    console::log("value = $value");

} catch (\Exception $e) {
    console::error('exception');
}
