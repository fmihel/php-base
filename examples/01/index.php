<?php

/**
 * простой пример , быстрый старт
 */
use fmihel\base\Base;
use fmihel\base\exceptions\BaseNotConnect;
use fmihel\console;

require_once __DIR__ . '/../../vendor/autoload.php';
require_once __DIR__ . '/../config.php';

try {

    Base::connect(
        config['server'],
        config['user'],
        config['pass'],
        config['baseName'],
        config['alias']
    );
    $row = Base::row('select * from `users`', 'test');
    // $row = Base::row('select * from `users` where 1<0', 'test');
    // $row = Base::row('insert into `users` (NAME,AGE) value ("NEW",56)', 'test');

    console::log($row);

} catch (BaseNotConnect $e) {
    console::log('error connect');
} catch (\Exception $e) {
    console::log('exception');
}
