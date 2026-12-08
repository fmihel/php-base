<?php

/**
 * пример работы с транзакицями
 */

use fmihel\base\Base;
use fmihel\base\Table;
use fmihel\console;

require_once __DIR__ . '/../../vendor/autoload.php';
require_once __DIR__ . '/../config.php';

Base::connect(config['server'], config['user'], config['pass'], config['baseName'], config['alias']);

try {
    Table::update([
        'table'   => 'users',
        'data'    => ['NAME' => 'RENAME','ID_USER' => 1],
        'where'   => 'ID_USER=?ID_USER',
        'execute' => true,
        'log'     => false,
        'alias'   => 'test'
    ]);

    $rows = Base::rows('select * from `users` where 1>0', 'test');
    console::table($rows);

    $ID = Table::insert([
        'table'   => 'users',
        'data'    => ['NAME' => 'INSERTED','AGE' => 333],
        'execute' => true,
        'log'     => false,
        'alias'   => 'test'
    ]);

    $rows = Base::rows('select * from `users` where 1>0', 'test');
    console::table($rows);
    console::log("insert ID_USER = $ID");

    $ID = Table::insertOrUpdate([
        'table'   => 'users',
        'data'    => ['NAME' => 'MODIF','ID_USER' => 2],
        'execute' => true,
        'log'     => false,
        'alias'   => 'test'
    ]);
    $rows = Base::rows('select * from `users` where 1>0', 'test');
    console::table($rows);
    console::log("insert or update ID_USER = $ID");

    Table::delete([
        'table' => 'users',
        'alias' => 'test',
        'where' => 'ID_USER=2 or ID_USER=3'
    ]);
    $rows = Base::rows('select * from `users` where 1>0', 'test');
    console::table($rows);
    console::log("delete");





} catch (\Exception $e) {
    console::error($e);

}
