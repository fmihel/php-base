<?php

/**
 * пример работы с транзакицями
 */

use fmihel\base\Base;
use fmihel\console;

require_once __DIR__ . '/../../vendor/autoload.php';
require_once __DIR__ . '/../config.php';

Base::connect(config);

try {
    $short = Base::fieldsInfo('users', 'test');
    console::log($short);

    $types = Base::fieldsInfo('users', 'test', 'types');
    console::log($types);

    $full = Base::fieldsInfo('users', 'test', 'full');
    console::log($full);

    $prepare = Base::fieldsInfo('products', 'test', 'prepare');
    console::log($prepare);

} catch (\Exception $e) {
    console::error($e);

}
