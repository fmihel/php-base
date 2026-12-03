<?php
/**
 * пример работы с транзакицями
 */

use fmihel\base\Base;
use fmihel\console;

require_once __DIR__ . '/../../vendor/autoload.php';
require_once __DIR__ . '/../config.php';

Base::connect(config['server'], config['user'], config['pass'], config['baseName'], config['alias']);

try {
    Base::startTransaction('test');

    console::line();
    console::log('before');
    $rows = Base::rows('select * from `users`', 'test');
    console::table($rows);

    Base::query('update `users` set NAME = "CHANGE" where ID_USER=1', 'test');

    //----------------------------------------------
    Base::rollback('test');
    //----------------------------------------------

    console::log('after');
    $rows = Base::rows('select * from `users`', 'test');
    console::table($rows);

} catch (\Exception $e) {
    console::error($e);
    Base::rollback('test');
}
