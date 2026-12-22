<?php

/**
 * простой пример , быстрый старт
 */
use fmihel\base\Base;
use fmihel\base\exceptions\BaseException;
use fmihel\base\exceptions\ConnectError;
use fmihel\console;

require_once __DIR__ . '/../../vendor/autoload.php';
require_once __DIR__ . '/../config.php';

Base::connect(
    config['server'],
    config['user'],
    config['pass'],
    config['baseName'],
    config['alias']
);

try {

    $row = Base::row('select * from `users`', 'test');
    // throw new \Exception('ttt');
    // $row = Base::row('select * from `users` where 1<0', 'test');
    // $row = Base::row('insert into `users` (NAME,AGE) value ("NEW",56)', 'test');

    console::log($row);

} catch (ConnectError $e) {
    console::log('error connect');
} catch (BaseException $e) {
    console::log('error base');
} catch (\Exception $e) {
    console::error($e);
}
