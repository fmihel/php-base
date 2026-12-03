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

} catch (\Exception $e) {
    console::error($e);
}
