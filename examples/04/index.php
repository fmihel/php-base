<?php

/**
 * пример работы с prepare execute
 */

use fmihel\base\Base;
use fmihel\console;

require_once __DIR__ . '/../../vendor/autoload.php';
require_once __DIR__ . '/../config.php';

Base::connect(config['server'], config['user'], config['pass'], config['baseName'], config['alias']);

try {

    $prepare = Base::prepare("update `users` set NAME = ? where ID_USER = ?", 'test');

    Base::execute($prepare, ["NAME" => 'Mike', "ID_USER" => 1]);

    Base::execute($prepare, ["NAME" => 'Soma', "ID_USER" => 2]);

    Base::execute($prepare, ["NAME" => 'Boris', "ID_USER" => 3]);

    $rows = Base::rows('select * from `users`', 'test');
    console::table($rows);

} catch (\Exception $e) {
    console::error($e);
}
