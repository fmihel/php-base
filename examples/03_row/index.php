<?php

use fmihel\base\Base;
use fmihel\console;

require_once __DIR__ . '/../../vendor/autoload.php';
require_once __DIR__ . '/../config.php';

Base::connect(config['server'], config['user'], config['pass'], config['baseName'], config['alias']);

try {
    $row = Base::row('select * from `users` where ID_USER = 5', 'test');
    console::log($row);

} catch (\Exception $e) {
    console::log('default generate exception');
}

try {
    $row = Base::row('select * from `users` where ID_USER = 5', 'test', ['default' => []]);
    console::log($row);

} catch (\Exception $e) {
    console::error($e);
}

try {
    $rows = Base::rows('select * from `users` where ID_USER = 5', 'test');
    console::log($rows);

} catch (\Exception $e) {
    console::error($e);
}
