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
        'log'     => true,
        'alias'   => 'test'
    ]);


} catch (\Exception $e) {
    console::error($e);

}
